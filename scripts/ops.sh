#!/usr/bin/env bash
# MediSlot operations (Milestone 7). Run by .github/workflows/operations.yml and by the deploy
# pipeline (drift-check). Needs AWS credentials, AWS_REGION and ENVIRONMENT_NAME.
#
#   scripts/ops.sh stack-errors STACK     print why a stack deployment failed (used by the pipeline)
#   scripts/ops.sh clear-failed-create STACK  remove a stack left in ROLLBACK_COMPLETE (used by the pipeline)
#   scripts/ops.sh drift-check            detect drift on every stack; prints IN_SYNC / DRIFTED
#   scripts/ops.sh dr-drill               restore RDS (point in time, incl. appointments) and the slot-state table
#                                         (DynamoDB PITR) into temporary copies, measure the restore
#                                         times, verify the copies, delete them
#   scripts/ops.sh teardown CONFIRMATION  delete every stack (newest first), emptying the buckets;
#                                         CONFIRMATION must be DELETE-medislot-<env>
#   scripts/ops.sh notifications-check    walk EventBridge -> SQS -> dispatcher -> SNS -> e-mail for the last
#                                         24 hours and name the first broken stage
#   scripts/ops.sh notifications-subscription  make sure NOTIFICATION_EMAIL is subscribed and confirmed
#                                         (re-sends the confirmation e-mail when it expired; used by the deploy)
#   scripts/ops.sh notifications-redrive  send the notifications in the dead-letter queue again
#
# Results are appended to $GITHUB_STEP_SUMMARY when it is set (the run summary in GitHub).
set -euo pipefail

: "${AWS_REGION:?AWS_REGION is required}"
: "${ENVIRONMENT_NAME:?ENVIRONMENT_NAME is required}"
ENV="$ENVIRONMENT_NAME"
SUMMARY="${GITHUB_STEP_SUMMARY:-/dev/stdout}"

# Deployment order. Teardown walks it backwards.
STACKS=(network data security schema-init authentication workflows observability dashboard)

stack_name() { echo "medislot-${ENV}-$1"; }

stack_exists() {
  aws cloudformation describe-stacks --stack-name "$(stack_name "$1")" --region "$AWS_REGION" >/dev/null 2>&1
}

stack_output() {
  aws cloudformation describe-stacks --stack-name "$(stack_name "$1")" --region "$AWS_REGION" \
    --query "Stacks[0].Outputs[?OutputKey=='$2'].OutputValue | [0]" --output text
}

drift_check() {
  local drifted=0
  echo "### Drift detection (${ENV})" >>"$SUMMARY"
  echo "| Stack | Drift status |" >>"$SUMMARY"
  echo "|---|---|" >>"$SUMMARY"
  for short in "${STACKS[@]}"; do
    stack_exists "$short" || { echo "| $(stack_name "$short") | not deployed |" >>"$SUMMARY"; continue; }
    local id status detection
    id="$(aws cloudformation detect-stack-drift --stack-name "$(stack_name "$short")" --region "$AWS_REGION" \
      --query StackDriftDetectionId --output text)"
    for _ in $(seq 1 60); do
      detection="$(aws cloudformation describe-stack-drift-detection-status --stack-drift-detection-id "$id" \
        --region "$AWS_REGION" --query DetectionStatus --output text)"
      [[ "$detection" != "DETECTION_IN_PROGRESS" ]] && break
      sleep 5
    done
    status="$(aws cloudformation describe-stack-drift-detection-status --stack-drift-detection-id "$id" \
      --region "$AWS_REGION" --query StackDriftStatus --output text)"
    echo "$(stack_name "$short"): ${status} (${detection})"
    echo "| $(stack_name "$short") | ${status} |" >>"$SUMMARY"
    if [[ "$status" == "DRIFTED" ]]; then
      drifted=1
      aws cloudformation describe-stack-resource-drifts --stack-name "$(stack_name "$short")" --region "$AWS_REGION" \
        --stack-resource-drift-status-filters MODIFIED DELETED \
        --query "StackResourceDrifts[].[LogicalResourceId,StackResourceDriftStatus]" --output table || true
    fi
  done
  if [[ "$drifted" == 1 ]]; then
    echo "::warning::At least one stack has drifted from its template. Redeploy, or revert the manual change shown above."
  fi
}

dr_drill() {
  local source_db="medislot-${ENV}-mysql" drill_db="medislot-${ENV}-dr-drill"
  local table="medislot-${ENV}-slot-state" drill_table="medislot-${ENV}-slot-state-dr-drill"
  local subnet_group sg started finished rds_seconds ddb_seconds source_count restored_count

  echo "== RDS point-in-time restore of ${source_db} =="
  subnet_group="$(aws rds describe-db-instances --db-instance-identifier "$source_db" --region "$AWS_REGION" \
    --query "DBInstances[0].DBSubnetGroup.DBSubnetGroupName" --output text)"
  sg="$(aws rds describe-db-instances --db-instance-identifier "$source_db" --region "$AWS_REGION" \
    --query "DBInstances[0].VpcSecurityGroups[0].VpcSecurityGroupId" --output text)"
  started="$(date +%s)"
  aws rds restore-db-instance-to-point-in-time --region "$AWS_REGION" \
    --source-db-instance-identifier "$source_db" --target-db-instance-identifier "$drill_db" \
    --use-latest-restorable-time --db-instance-class db.t3.micro --db-subnet-group-name "$subnet_group" \
    --vpc-security-group-ids "$sg" --no-publicly-accessible --no-multi-az \
    --tags Key=Project,Value=MediSlot Key=Environment,Value="$ENV" Key=Purpose,Value=dr-drill >/dev/null
  aws rds wait db-instance-available --db-instance-identifier "$drill_db" --region "$AWS_REGION"
  finished="$(date +%s)"
  rds_seconds=$((finished - started))
  echo "RDS restore available after ${rds_seconds}s"
  aws rds describe-db-instances --db-instance-identifier "$drill_db" --region "$AWS_REGION" \
    --query "DBInstances[0].[DBInstanceStatus,Endpoint.Address,LatestRestorableTime]" --output table
  aws rds delete-db-instance --db-instance-identifier "$drill_db" --skip-final-snapshot \
    --delete-automated-backups --region "$AWS_REGION" >/dev/null

  echo "== DynamoDB point-in-time restore of ${table} =="
  started="$(date +%s)"
  aws dynamodb restore-table-to-point-in-time --region "$AWS_REGION" --source-table-name "$table" \
    --target-table-name "$drill_table" --use-latest-restorable-time >/dev/null
  aws dynamodb wait table-exists --table-name "$drill_table" --region "$AWS_REGION"
  until [[ "$(aws dynamodb describe-table --table-name "$drill_table" --region "$AWS_REGION" \
      --query Table.TableStatus --output text)" == "ACTIVE" ]]; do sleep 10; done
  finished="$(date +%s)"
  ddb_seconds=$((finished - started))
  source_count="$(aws dynamodb scan --table-name "$table" --select COUNT --region "$AWS_REGION" --query Count --output text)"
  restored_count="$(aws dynamodb scan --table-name "$drill_table" --select COUNT --region "$AWS_REGION" --query Count --output text)"
  echo "DynamoDB restore ACTIVE after ${ddb_seconds}s; items: source=${source_count} restored=${restored_count}"
  aws dynamodb delete-table --table-name "$drill_table" --region "$AWS_REGION" >/dev/null

  {
    echo "### DR drill ($(date -u +%Y-%m-%dT%H:%MZ), ${ENV})"
    echo "| Component | Restore method | Measured restore time | Verification |"
    echo "|---|---|---|---|"
    echo "| RDS MySQL \`${source_db}\` | point-in-time (latest restorable time) | ${rds_seconds} s | instance available, endpoint resolved |"
    echo "| DynamoDB \`${table}\` | PITR (latest restorable time) | ${ddb_seconds} s | items source=${source_count}, restored=${restored_count} |"
    echo
    echo "Temporary copies were deleted. Copy this table into docs/operations.md (DR drill record)."
  } >>"$SUMMARY"
}

empty_bucket() {
  local bucket="$1"
  [[ -n "$bucket" && "$bucket" != "None" ]] || return 0
  aws s3api head-bucket --bucket "$bucket" --region "$AWS_REGION" >/dev/null 2>&1 || return 0
  echo "Emptying s3://${bucket} (all object versions)"
  while true; do
    local objects
    objects="$(aws s3api list-object-versions --bucket "$bucket" --region "$AWS_REGION" --max-items 500 --output json \
      | jq -c '[(.Versions // [])[], (.DeleteMarkers // [])[] | {Key, VersionId}]')"
    [[ "$(echo "$objects" | jq 'length')" -gt 0 ]] || break
    aws s3api delete-objects --bucket "$bucket" --region "$AWS_REGION" \
      --delete "$(echo "$objects" | jq -c '{Objects: ., Quiet: true}')" >/dev/null
  done
}

teardown() {
  local confirmation="${1:-}"
  [[ "$confirmation" == "DELETE-medislot-${ENV}" ]] || {
    echo "::error::Teardown needs the confirmation DELETE-medislot-${ENV}"; exit 1; }
  echo "### Teardown (${ENV})" >>"$SUMMARY"
  for (( i=${#STACKS[@]}-1; i>=0; i-- )); do
    local short="${STACKS[$i]}"
    stack_exists "$short" || continue
    if [[ "$short" == "data" ]]; then
      empty_bucket "$(stack_output data AssetsBucketName)"
      empty_bucket "$(stack_output data ReportsBucketName)"
    fi
    echo "Deleting $(stack_name "$short")"
    aws cloudformation delete-stack --stack-name "$(stack_name "$short")" --region "$AWS_REGION"
    aws cloudformation wait stack-delete-complete --stack-name "$(stack_name "$short")" --region "$AWS_REGION"
    echo "- deleted $(stack_name "$short")" >>"$SUMMARY"
  done
  echo "Teardown complete. The RDS instance left a final snapshot (DeletionPolicy: Snapshot)." | tee -a "$SUMMARY"
}

clear_failed_create() {
  # A stack whose FIRST creation failed sits in ROLLBACK_COMPLETE and can never be updated.
  # It holds no resources, so delete it and let the deploy create it again. Stacks that
  # failed an UPDATE (UPDATE_ROLLBACK_COMPLETE) are healthy and are left alone.
  local stack="$1" status
  status="$(aws cloudformation describe-stacks --stack-name "$stack" --region "$AWS_REGION" \
    --query "Stacks[0].StackStatus" --output text 2>/dev/null || echo "NONE")"
  if [[ "$status" == "ROLLBACK_COMPLETE" ]]; then
    echo "Stack ${stack} is ROLLBACK_COMPLETE from an earlier failed create; deleting it before deploying again."
    aws cloudformation delete-stack --stack-name "$stack" --region "$AWS_REGION"
    aws cloudformation wait stack-delete-complete --stack-name "$stack" --region "$AWS_REGION"
  fi
}

stack_errors() {
  # Print why a stack deployment failed (the pipeline calls this after a failed deploy).
  local stack="$1" status
  status="$(aws cloudformation describe-stacks --stack-name "$stack" --region "$AWS_REGION" \
    --query "Stacks[0].StackStatus" --output text 2>/dev/null || echo "UNKNOWN")"
  echo "::error::Stack ${stack} failed (status ${status}). First failure reasons, newest first:"
  aws cloudformation describe-stack-events --stack-name "$stack" --region "$AWS_REGION" --max-items 60 \
    --query "StackEvents[?contains(ResourceStatus,'FAILED') && ResourceStatusReason!='Resource update cancelled' && ResourceStatusReason!='Resource creation cancelled'].[Timestamp,LogicalResourceId,ResourceStatusReason]" \
    --output table || true
  if aws cloudformation describe-stack-events --stack-name "$stack" --region "$AWS_REGION" --max-items 60 \
      --query "StackEvents[].ResourceStatusReason" --output text 2>/dev/null \
      | grep -qiE "not authorized|AccessDenied|is not authorized to perform"; then
    echo "::error::The GitHub deploy role (secret AWS_ROLE_ARN) is missing a permission named above. Add it to that role and run the deploy again."
  fi
  case "$status" in
    *ROLLBACK_FAILED)
      echo "::error::The stack is stuck in ${status}. In CloudFormation choose 'Continue update rollback' (or delete the stack if it was never created), then rerun." ;;
    ROLLBACK_COMPLETE)
      echo "::error::The stack was never created successfully. Fix the reason above and rerun; the next deploy removes the failed stack automatically." ;;
  esac
}

# =====================================================================================
# Notifications: EventBridge -> SQS -> notification-dispatcher -> SNS topic -> e-mail
# =====================================================================================
# The dispatcher publishes every notification to ONE SNS topic. Nobody receives anything
# unless an e-mail address is subscribed to that topic AND the subscription is confirmed
# (SNS sends an "AWS Notification - Subscription Confirmation" e-mail; an unconfirmed
# subscription is deleted by SNS after 3 days, and redeploying with the same address does
# NOT create it again because CloudFormation sees no change).

# Write a GitHub annotation (::warning:: / ::error::) plus a plain line in the run summary.
note() {
  local level="$1"; shift
  echo "::${level}::$*"
  [[ -n "${GITHUB_STEP_SUMMARY:-}" ]] && echo "- **${level}**: $*" >>"$GITHUB_STEP_SUMMARY"
  return 0
}

notification_topic_arn() {
  local arn
  arn="$(stack_output workflows NotificationTopicArn 2>/dev/null || true)"
  [[ "$arn" == "None" ]] && arn=""
  echo "$arn"
}

queue_url() {
  aws sqs get-queue-url --queue-name "$1" --region "$AWS_REGION" --query QueueUrl --output text 2>/dev/null || true
}

queue_depth() {  # "<waiting> <in flight>"
  local url; url="$(queue_url "$1")"
  [[ -z "$url" ]] && { echo "missing missing"; return 0; }
  aws sqs get-queue-attributes --queue-url "$url" --region "$AWS_REGION" \
    --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible \
    --query "[Attributes.ApproximateNumberOfMessages, Attributes.ApproximateNumberOfMessagesNotVisible]" \
    --output text 2>/dev/null || echo "? ?"
}

log_count() {  # matches of a log pattern in one log group over the last 24 hours
  local group="$1" pattern="$2" since
  since=$(( ($(date +%s) - 86400) * 1000 ))
  aws logs filter-log-events --log-group-name "$group" --region "$AWS_REGION" --start-time "$since" \
    --filter-pattern "\"${pattern}\"" --max-items 1000 --query "length(events)" --output text 2>/dev/null || echo "?"
}

sns_sum() {  # sum of one AWS/SNS metric for the notification topic over the last 24 hours
  aws cloudwatch get-metric-statistics --namespace AWS/SNS --metric-name "$1" --region "$AWS_REGION" \
    --dimensions "Name=TopicName,Value=medislot-${ENV}-notifications" \
    --start-time "$(date -u -d '-1 day' +%Y-%m-%dT%H:%M:%SZ)" --end-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --period 86400 --statistics Sum --query "sum(Datapoints[].Sum)" --output text 2>/dev/null || echo "?"
}

# Make sure somebody can actually read the notifications. Run by the deploy pipeline after the
# workflows stack. When NOTIFICATION_EMAIL is set but its subscription has disappeared (never
# confirmed within 3 days), it is subscribed again so a fresh confirmation e-mail is sent.
notifications_subscription() {
  local topic subs confirmed pending wanted="${NOTIFICATION_EMAIL:-}"
  topic="$(notification_topic_arn)"
  if [[ -z "$topic" ]]; then
    note warning "The workflows stack has no NotificationTopicArn output yet, so notifications cannot be checked."
    return 0
  fi
  if ! subs="$(aws sns list-subscriptions-by-topic --topic-arn "$topic" --region "$AWS_REGION" \
      --query "Subscriptions[].[Protocol,Endpoint,SubscriptionArn]" --output text 2>/dev/null)"; then
    note warning "Could not list the subscriptions of ${topic} (the role needs sns:ListSubscriptionsByTopic). Check them in the SNS console."
    return 0
  fi
  confirmed="$(awk '$3 ~ /^arn:/ {print $2}' <<<"$subs" | paste -sd, -)"
  pending="$(awk '$3 == "PendingConfirmation" {print $2}' <<<"$subs" | paste -sd, -)"

  if [[ -n "$wanted" ]] && ! grep -qiF -- "$wanted" <<<"$subs"; then
    # Set in GitHub, but SNS has no subscription for it: it expired unconfirmed. Ask again.
    if aws sns subscribe --topic-arn "$topic" --protocol email --notification-endpoint "$wanted" \
        --region "$AWS_REGION" >/dev/null 2>&1; then
      note warning "No subscription existed for NOTIFICATION_EMAIL (an unconfirmed one expires after 3 days). A new confirmation e-mail was sent to ${wanted}: open 'AWS Notification - Subscription Confirmation' (check spam) and click 'Confirm subscription'."
      pending="${pending:+$pending,}$wanted"
    else
      note error "NOTIFICATION_EMAIL is ${wanted} but it is not subscribed to ${topic}, and subscribing it failed (the role needs sns:Subscribe). Subscribe it in the SNS console."
    fi
  fi

  if [[ -n "$confirmed" ]]; then
    echo "Notification e-mails are delivered to: ${confirmed}"
    [[ -n "${GITHUB_STEP_SUMMARY:-}" ]] && echo "- Notification e-mails are delivered to: ${confirmed}" >>"$GITHUB_STEP_SUMMARY"
  fi
  if [[ -n "$pending" ]]; then
    note warning "Waiting for confirmation: ${pending}. SNS sends NOTHING to an address until its 'Confirm subscription' link is clicked."
  fi
  if [[ -z "$confirmed" && -z "$pending" ]]; then
    note warning "Nobody is subscribed to ${topic}, so no booking, cancellation, waitlist or reminder e-mail reaches anyone. Set the repository variable NOTIFICATION_EMAIL (Settings > Secrets and variables > Actions > Variables), run the deploy again and confirm the e-mail SNS sends."
  fi
  return 0
}

# Walk the whole notification path for the last 24 hours and name the first broken stage.
notifications_check() {
  local topic rule_state esm_state q dlq published publish_fail not_configured dispatched msg_failed sns_failed \
        sns_pub sns_delivered sns_fail problem="" g
  topic="$(notification_topic_arn)"
  echo "### Notification pipeline (${ENV}, last 24 hours)" >>"$SUMMARY"

  rule_state="$(aws events describe-rule --name "medislot-${ENV}-notification-events" \
    --event-bus-name "medislot-${ENV}-events" --region "$AWS_REGION" --query State --output text 2>/dev/null || echo MISSING)"
  esm_state="$(aws lambda list-event-source-mappings --function-name "medislot-${ENV}-notification-dispatcher" \
    --region "$AWS_REGION" --query "EventSourceMappings[0].State" --output text 2>/dev/null || echo MISSING)"
  q="$(queue_depth "medislot-${ENV}-notifications")"
  dlq="$(queue_depth "medislot-${ENV}-notifications-dlq")"

  published=0; publish_fail=0; not_configured=0
  for g in booking-domain doctor-domain reschedule-saga waitlist-promotion offer-expiry-sweeper; do
    local f c
    f="$(log_count "/medislot/${ENV}/lambda/${g}" event_publish_failed)"
    c="$(log_count "/medislot/${ENV}/lambda/${g}" event_bus_not_configured)"
    [[ "$f" =~ ^[0-9]+$ ]] && publish_fail=$((publish_fail + f))
    [[ "$c" =~ ^[0-9]+$ ]] && not_configured=$((not_configured + c))
  done
  published="$(log_count "/medislot/${ENV}/lambda/booking-domain" appointment_booked)"
  dispatched="$(log_count "/medislot/${ENV}/lambda/notification-dispatcher" notification_dispatched)"
  msg_failed="$(log_count "/medislot/${ENV}/lambda/notification-dispatcher" notification_message_failed)"
  sns_failed="$(log_count "/medislot/${ENV}/lambda/notification-dispatcher" notification_publish_failed)"
  sns_pub="$(sns_sum NumberOfMessagesPublished)"
  sns_delivered="$(sns_sum NumberOfNotificationsDelivered)"
  sns_fail="$(sns_sum NumberOfNotificationsFailed)"

  {
    echo "| Stage | Result |"
    echo "|---|---|"
    echo "| Bookings made (booking-domain log) | ${published} |"
    echo "| Events NOT put on EventBridge (event_publish_failed) | ${publish_fail} |"
    echo "| Lambdas without EVENT_BUS_NAME (event_bus_not_configured) | ${not_configured} |"
    echo "| EventBridge rule medislot-${ENV}-notification-events | ${rule_state} |"
    echo "| SQS notifications queue (waiting / in flight) | ${q/ / / } |"
    echo "| SQS notifications DLQ (waiting) | ${dlq%% *} |"
    echo "| Dispatcher SQS trigger | ${esm_state} |"
    echo "| Notifications published by the dispatcher | ${dispatched} |"
    echo "| Dispatcher messages that failed | ${msg_failed} (SNS publish errors: ${sns_failed}) |"
    echo "| SNS published / delivered / failed | ${sns_pub} / ${sns_delivered} / ${sns_fail} |"
  } >>"$SUMMARY"

  if [[ "$not_configured" =~ ^[0-9]+$ && "$not_configured" -gt 0 ]]; then
    problem="Some Lambdas have no EVENT_BUS_NAME, so their events are never sent. Redeploy the authentication and workflows stacks."
  elif [[ "$publish_fail" =~ ^[0-9]+$ && "$publish_fail" -gt 0 ]]; then
    problem="Events could not be put on EventBridge. Read event_publish_failed in /medislot/${ENV}/lambda/booking-domain (permission events:PutEvents, or the events VPC endpoint)."
  elif [[ "$rule_state" != "ENABLED" ]]; then
    problem="The EventBridge rule medislot-${ENV}-notification-events is ${rule_state}. Enable it or redeploy the workflows stack."
  elif [[ "$esm_state" != "Enabled" ]]; then
    problem="The SQS trigger of medislot-${ENV}-notification-dispatcher is ${esm_state}, so queued notifications are not processed."
  elif [[ "${dlq%% *}" =~ ^[0-9]+$ && "${dlq%% *}" -gt 0 ]] || [[ "$msg_failed" =~ ^[0-9]+$ && "$msg_failed" -gt 0 ]]; then
    problem="The dispatcher is failing. Read notification_message_failed / notification_publish_failed in /medislot/${ENV}/lambda/notification-dispatcher, fix the cause, then run: scripts/ops.sh notifications-redrive"
  elif [[ "$sns_delivered" =~ ^[0-9.]+$ && "${sns_delivered%.*}" -eq 0 && "$sns_pub" =~ ^[0-9.]+$ && "${sns_pub%.*}" -gt 0 ]]; then
    problem="SNS received ${sns_pub} notifications but delivered none: nobody confirmed a subscription to the topic (see below)."
  fi
  if [[ -n "$problem" ]]; then
    note error "$problem"
  else
    echo "No broken stage found in the pipeline itself; the subscription check follows." | tee -a "$SUMMARY"
  fi
  [[ -n "$topic" ]] && NOTIFICATION_EMAIL="" notifications_subscription
  return 0
}

# Send the notifications that landed in the DLQ once more (after the cause was fixed). The
# dispatcher is exactly-once per recipient, so nothing already delivered is sent twice.
notifications_redrive() {
  local url arn waiting
  url="$(queue_url "medislot-${ENV}-notifications-dlq")"
  [[ -z "$url" ]] && { note error "Queue medislot-${ENV}-notifications-dlq not found."; exit 1; }
  arn="$(aws sqs get-queue-attributes --queue-url "$url" --region "$AWS_REGION" --attribute-names QueueArn \
    --query Attributes.QueueArn --output text)"
  waiting="$(queue_depth "medislot-${ENV}-notifications-dlq")"; waiting="${waiting%% *}"
  if [[ "$waiting" == "0" ]]; then
    echo "The notification DLQ is empty: nothing to redrive." | tee -a "$SUMMARY"
    return 0
  fi
  aws sqs start-message-move-task --source-arn "$arn" --region "$AWS_REGION" >/dev/null
  echo "Moving ${waiting} message(s) from the notification DLQ back to medislot-${ENV}-notifications." | tee -a "$SUMMARY"
}

case "${1:-}" in
  stack-errors) stack_errors "${2:?stack name required}" ;;
  clear-failed-create) clear_failed_create "${2:?stack name required}" ;;
  drift-check) drift_check ;;
  dr-drill) dr_drill ;;
  teardown) teardown "${2:-}" ;;
  notifications-check) notifications_check ;;
  notifications-subscription) notifications_subscription ;;
  notifications-redrive) notifications_redrive ;;
  *) echo "usage: $0 stack-errors STACK | clear-failed-create STACK | drift-check | dr-drill | teardown DELETE-medislot-<env>" \
          "| notifications-check | notifications-subscription | notifications-redrive"; exit 2 ;;
esac
