# Airflow failure summaries

1. Add a DAG scheduled every five minutes with overlapping runs disabled.
2. Configure Slack access, Nova Micro in Bedrock, AWS credentials, and a durable initial watermark. Document required Slack scopes and Bedrock role permissions for manual provisioning.
3. Capture the run start time; read and paginate Slack messages between the watermark and that time. Handle rate limits, retries, and timestamp boundaries.
4. Identify failure alerts and exclude summaries. Retain DAG, task, run, and attempt details.
5. Send bounded, sanitized alerts to Bedrock. Post a grouped summary with likely causes; label causes as suggestions.
6. Save the run start time after a successful post, or after a successful empty scan. Leave the watermark unchanged on failure; account for duplicate posts if saving fails after posting.
7. Verify pagination, empty runs, failures, retries, duplicate handling, and overlapping runs. Document setup and assess Nova Micro on representative alerts.

## Future diagnostic tools, in priority order

1. **Task logs:** Fetch a bounded, redacted excerpt for the failed attempt; include a usable link when available.
2. **Airflow run history:** Inspect recent attempts, upstream failures, and task status to distinguish recurring from isolated failures.
3. **Database checks:** Verify structured read-only queries on representative failures; migrate to a dedicated SELECT-only user.
4. **Deployment context:** Inspect the current code revision and recent deployments to identify changes near the failure.

Keep tools read-only, restrict their scope, and treat tool output as untrusted data. Add them only after reviewing credentials and access.
