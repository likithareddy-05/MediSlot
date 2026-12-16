"""Logout puts the access token's jti on a DynamoDB denylist, and the authorizer
rejects that token with 401 ("Unauthorized") on the very next request.

Flow under test: log in (signed JWT) -> GET /patient/me is allowed ->
POST /auth/logout -> GET /patient/me with the SAME token is rejected.
"""
import json
import os
import re
import sys
import time
import unittest
from pathlib import Path

import jwt

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "lambdas" / "auth"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
TEMPLATE = (ROOT / "infrastructure" / "authentication.yaml").read_text()
RULES = re.search(r"ROLE_ROUTE_RULES: '(\{.*?\})'", TEMPLATE).group(1)
for key, value in {"AWS_DEFAULT_REGION": "ap-south-1", "AWS_ACCESS_KEY_ID": "t",
                   "AWS_SECRET_ACCESS_KEY": "t", "JWT_SIGNING_SECRET_PARAMETER": "/x",
                   "REFRESH_TOKENS_TABLE": "t", "ROLE_ROUTE_RULES": RULES}.items():
    os.environ.setdefault(key, value)

import aws_stubs  # noqa: E402,F401
import authorizer  # noqa: E402
import logout  # noqa: E402

SECRET = "test-secret-that-is-long-enough-for-hs256"
ARN = "arn:aws:execute-api:ap-south-1:123456789012:abc123/dev/{}/{}"


class FakeTable:
    """Just enough of a DynamoDB Table for put_item / get_item."""

    def __init__(self):
        self.items = {}

    def put_item(self, Item, **kwargs):
        self.items[(Item["user_id"], Item["token_id"])] = dict(Item)
        return {}

    def get_item(self, Key, **kwargs):
        item = self.items.get((Key["user_id"], Key["token_id"]))
        return {"Item": dict(item)} if item else {}


def make_token(jti="41", role="PATIENT", sub="7", ttl=900):
    now = int(time.time())
    return jwt.encode({"sub": sub, "role": role, "jti": jti, "iat": now,
                       "exp": now + ttl, "iss": "medislot"}, SECRET, algorithm="HS256")


class Ctx:
    aws_request_id = "req-1"


class LogoutDenylistTests(unittest.TestCase):
    def setUp(self):
        self.table = FakeTable()
        authorizer._jwt_secret = SECRET
        authorizer._auth_table = self.table
        logout._jwt_secret = SECRET
        logout.refresh_tokens_table = self.table
        self._orig_revoke = logout.revoke_refresh_token
        self.revoked_refresh = []
        logout.revoke_refresh_token = lambda token, user: self.revoked_refresh.append((token, user))

    def tearDown(self):
        logout.revoke_refresh_token = self._orig_revoke

    def authorize(self, token, method="GET", path="patient/me"):
        return authorizer.lambda_handler(
            {"authorizationToken": f"Bearer {token}", "methodArn": ARN.format(method, path)}, Ctx())

    def do_logout(self, token, body=None):
        event = {"headers": {"Authorization": f"Bearer {token}"}}
        if body is not None:
            event["body"] = json.dumps(body)
        return logout.lambda_handler(event, Ctx())

    def test_token_works_before_logout_and_gets_401_after(self):
        token = make_token()
        allow = self.authorize(token)
        self.assertEqual(allow["policyDocument"]["Statement"][0]["Effect"], "Allow")

        result = self.do_logout(token, {"refresh_token": "opaque-refresh"})
        self.assertEqual(result["statusCode"], 200)

        with self.assertRaises(Exception) as caught:
            self.authorize(token)
        # API Gateway maps exactly this message to HTTP 401.
        self.assertEqual(str(caught.exception), "Unauthorized")

    def test_logout_writes_denylist_entry_with_token_expiry(self):
        token = make_token(jti="99")
        exp = jwt.decode(token, SECRET, algorithms=["HS256"], issuer="medislot")["exp"]
        self.do_logout(token, {"refresh_token": "opaque-refresh"})

        item = self.table.items[("JTI#99", "DENYLIST")]
        self.assertEqual(item["token_type"], "DENYLIST")
        self.assertEqual(item["status"], "REVOKED")
        self.assertEqual(item["revoked_user_id"], "7")
        self.assertEqual(item["expires_at"], exp)
        self.assertEqual(self.revoked_refresh, [("opaque-refresh", "7")])

    def test_refresh_token_is_optional(self):
        token = make_token(jti="5")
        self.assertEqual(self.do_logout(token)["statusCode"], 200)
        self.assertIn(("JTI#5", "DENYLIST"), self.table.items)
        self.assertEqual(self.revoked_refresh, [])

    def test_other_sessions_keep_working(self):
        first, second = make_token(jti="1"), make_token(jti="2")
        self.do_logout(first)
        with self.assertRaises(Exception):
            self.authorize(first)
        allow = self.authorize(second)
        self.assertEqual(allow["policyDocument"]["Statement"][0]["Effect"], "Allow")

    def test_expired_denylist_entry_is_ignored(self):
        # DynamoDB TTL deletes lazily; an entry past expires_at must not block.
        self.table.put_item(Item={"user_id": "JTI#3", "token_id": "DENYLIST",
                                  "expires_at": int(time.time()) - 1})
        allow = self.authorize(make_token(jti="3"))
        self.assertEqual(allow["policyDocument"]["Statement"][0]["Effect"], "Allow")

    def test_rejection_is_logged_with_reason(self):
        token = make_token(jti="8")
        self.do_logout(token)
        with self.assertLogs(authorizer.logger, level="INFO") as logs, self.assertRaises(Exception):
            self.authorize(token)
        line = next(json.loads(m.split(":", 2)[2]) for m in logs.output if "authorization_rejected" in m)
        self.assertEqual(line["status"], 401)
        self.assertEqual(line["reason"], "InvalidTokenError: token revoked (logged out)")


if __name__ == "__main__":
    unittest.main()
