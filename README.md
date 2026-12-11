# Jira Cloud Ticket Monitoring with Elastic Agent and Elasticsearch

End-to-end working implementation — no Logstash or Python needed.

## 1. Architecture and prerequisites

Jira Cloud REST API → Fleet-managed Elastic Agent (HTTP JSON) → response split → ingest pipeline → historical data stream → continuous latest transform → Kibana dashboard.

Validated lab: Elastic Agent 9.5.5, Ubuntu, project SCRUM, six tickets, HTTP JSON package 1.25.0. Ensure agent connectivity to Jira and Elasticsearch, a healthy Fleet policy, and privileges to manage ingest pipelines, templates and transforms.

## 2. Create and test API token

Generate a token at https://id.atlassian.com/manage-profile/security/api-tokens. Use a read-only account with permission to browse the project. Revoke any previously exposed token. Never paste a live token into documentation or shell history.

Run on the agent server; enter the token at the password prompt. Replace the email if needed.

```bash
curl -i -u "YOUR_EMAIL" -H "Accept: application/json" \
"https://cloudbaby318.atlassian.net/rest/api/3/myself"

curl -i -u "YOUR_EMAIL" -H "Accept: application/json" \
"https://cloudbaby318.atlassian.net/rest/api/3/search/jql?jql=project%3DSCRUM&fields=summary,status,priority,assignee,created,updated,project&maxResults=100"

curl -u "YOUR_EMAIL" -H "Accept: application/json" \
"https://cloudbaby318.atlassian.net/rest/api/3/project/search"
```

Expected HTTP 200, an issues array and isLast:true for this small project. Direct site URL assumes a compatible API token; scoped tokens may require the Atlassian API gateway and cloud ID.

## 3. Create ingest pipeline (Kibana Dev Tools)

```http
PUT _ingest/pipeline/jira-ticket-pipeline
{
  "description": "Parse Jira Cloud ticket information",
  "processors": [
    {
      "json": {
        "field": "message",
        "target_field": "jira.raw"
      }
    },
    {
      "script": {
        "lang": "painless",
        "source": """
          def issue = ctx.jira.raw;
          def fields = issue.fields;

          ctx.jira.ticket_id = issue.id;
          ctx.jira.ticket_number = issue.key;
          ctx.jira.ticket_name = fields.summary;

          if (fields.status != null) {
            ctx.jira.ticket_status = fields.status.name;
            if (fields.status.statusCategory != null) {
              ctx.jira.status_category = fields.status.statusCategory.name;
            }
          }

          ctx.jira.priority = fields.priority != null
            ? fields.priority.name : 'Not Set';
          ctx.jira.assignee = fields.assignee != null
            ? fields.assignee.displayName : 'Unassigned';

          if (fields.project != null) {
            ctx.jira.project_name = fields.project.name;
            ctx.jira.project_key = fields.project.key;
          }

          ctx.jira.created = fields.created;
          ctx.jira.updated = fields.updated;
          ctx.jira.ticket_url =
            'https://cloudbaby318.atlassian.net/browse/' + issue.key;
          ctx.jira.remove('raw');
        """
      }
    },
    {
      "date": {
        "field": "jira.created",
        "target_field": "jira.created",
        "formats": ["ISO8601", "yyyy-MM-dd'T'HH:mm:ss.SSSZ"],
        "if": "ctx.jira.created != null"
      }
    },
    {
      "date": {
        "field": "jira.updated",
        "target_field": "jira.updated",
        "formats": ["ISO8601", "yyyy-MM-dd'T'HH:mm:ss.SSSZ"],
        "if": "ctx.jira.updated != null"
      }
    }
  ]
}

GET _ingest/pipeline/jira-ticket-pipeline

POST _ingest/pipeline/jira-ticket-pipeline/_simulate
{
  "docs": [
    {
      "_source": {
        "message": "{\"id\":\"10005\",\"key\":\"SCRUM-6\",\"fields\":{\"summary\":\"Kale\",\"status\":{\"name\":\"To Do\",\"statusCategory\":{\"name\":\"To Do\"}},\"priority\":{\"name\":\"Medium\"},\"assignee\":null,\"project\":{\"name\":\"My Software Team\",\"key\":\"SCRUM\"},\"created\":\"2026-12-11T23:29:07.433+0530\",\"updated\":\"2026-12-11T23:29:07.951+0530\"}}"
      }
    }
  ]
}
```

Expected: jira.ticket_number = SCRUM-6, jira.ticket_status = To Do, jira.assignee = Unassigned, timestamps normalized to UTC.

## 4. Create component template

Install the Custom API Input package in Kibana first so the managed index template exists. Check the custom component template; if found, merge rather than overwrite any unrelated settings. If 404, create it.

```http
GET _component_template/logs-httpjson.generic@custom

PUT _component_template/logs-httpjson.generic@custom
{
  "template": {
    "mappings": {
      "properties": {
        "jira": {
          "properties": {
            "ticket_id": {"type": "keyword"},
            "ticket_number": {"type": "keyword"},
            "ticket_name": {"type": "keyword", "ignore_above": 4096},
            "ticket_status": {"type": "keyword"},
            "status_category": {"type": "keyword"},
            "priority": {"type": "keyword"},
            "assignee": {"type": "keyword"},
            "project_name": {"type": "keyword"},
            "project_key": {"type": "keyword"},
            "ticket_url": {"type": "keyword"},
            "created": {"type": "date"},
            "updated": {"type": "date"}
          }
        }
      }
    }
  }
}

GET _component_template/logs-httpjson.generic@custom

GET _index_template/logs-httpjson.generic

POST _index_template/_simulate_index/logs-httpjson.generic-default?filter_path=template.mappings.properties.jira,template.mappings.properties.event.dataset
```

Confirm the managed template references logs-httpjson.generic@custom and event.dataset is constant_keyword with value httpjson.generic. Template changes apply to newly created backing indices; if a stream already exists, check actual mappings before considering a rollover. Do not overwrite Fleet-managed templates.

## 5. Configure Fleet integration

Kibana → Integrations → Custom API input → Add integration (or edit existing integration) → select the policy assigned to the agent.

| Setting | Working value |
|---|---|
| Integration name | jira-ticket-monitoring1 |
| Dataset | httpjson.generic |
| Namespace | default |
| Ingest Pipeline | jira-ticket-pipeline |
| Request interval | 1m |
| Request HTTP Method | GET |
| Basic Auth Username | Jira email |
| Basic Auth Password | API token |
| Condition | Empty |
| OAuth2 settings | Empty |
| Request Body | Empty |
| Response Transforms | Empty |
| Response Pagination | Empty |
| Custom request cursor | Empty |

Request URL:

```text
https://cloudbaby318.atlassian.net/rest/api/3/search/jql?jql=project%3DSCRUM&fields=summary,status,priority,assignee,created,updated,project&maxResults=100
```

Request Transforms:

```yaml
- set:
    target: header.Accept
    value: application/json
```

Response Split (NOT Response Transforms):

```yaml
target: body.issues
type: array
keep_parent: false
```

Save and wait for the policy revision to apply. The response split must create one event for each ticket.

## 6. Verify Elastic Agent (Ubuntu)

```bash
sudo elastic-agent status
sudo elastic-agent status --output full
sudo elastic-agent inspect | grep -A 10 -B 5 'body.issues'
sudo elastic-agent inspect components --show-config | grep -E 'jira_tickets|httpjson.generic|jira-ticket-pipeline'
```

Expected effective configuration:

```yaml
response:
  split:
    keep_parent: false
    target: body.issues
    type: array
```

Do not publish full inspect output because it may contain credentials.

## 7. Validate ingestion (Dev Tools)

```http
GET _data_stream/logs-httpjson.generic-default

GET _cat/indices/*httpjson*?v&expand_wildcards=all

GET logs-httpjson.generic-default/_count

GET logs-httpjson.generic-default/_search
{
  "size": 10,
  "query": {
    "exists": {"field": "jira.ticket_number"}
  },
  "_source": ["@timestamp", "jira.*"],
  "sort": [{"@timestamp": "desc"}]
}

GET logs-httpjson.generic-default/_mapping?filter_path=*.mappings.properties.jira,*.mappings.properties.event.dataset
```

Actual initial result: 6 documents, with ticket ID, number, name, status, status category, priority, assignee, project, creation and update dates, and ticket URL.

## 8. Create continuous latest transform

Every successful poll stores another snapshot. Use the transform to maintain one current document per ticket.

```http
PUT _transform/jira-tickets-latest
{
  "source": {
    "index": "logs-httpjson.generic-default",
    "query": {
      "exists": {"field": "jira.ticket_id"}
    }
  },
  "latest": {
    "unique_key": ["jira.ticket_id"],
    "sort": "@timestamp"
  },
  "dest": {
    "index": "jira-tickets-latest"
  },
  "frequency": "1m",
  "sync": {
    "time": {
      "field": "@timestamp",
      "delay": "60s"
    }
  },
  "description": "Maintain latest Jira ticket information"
}

POST _transform/jira-tickets-latest/_start

GET _transform/jira-tickets-latest/_stats

GET jira-tickets-latest/_count

GET jira-tickets-latest/_search
{
  "size": 100,
  "_source": ["jira.*", "@timestamp"]
}
```

Validated: state started, health green, checkpoint 1, 6 documents processed and indexed, 0 index failures, 0 search failures, destination count 6. If already created, do not recreate the transform.

## 9. Validate status synchronization

Change a test ticket in Jira only if authorized. Wait for polling and the next checkpoint, then run:

```http
GET jira-tickets-latest/_search
{
  "query": {
    "term": {"jira.ticket_number": "SCRUM-6"}
  },
  "_source": ["jira.ticket_number", "jira.ticket_name", "jira.ticket_status", "jira.updated", "@timestamp"]
}

GET logs-httpjson.generic-default/_count

GET jira-tickets-latest/_count
```

The source count should increase; latest count should remain unchanged unless new tickets arrive. The live status-change test was recommended but not confirmed in the original lab.

## 10. Create Kibana data views

Stack Management → Data Views → Create data view.

- Historical: logs-httpjson.generic-default, timestamp @timestamp.
- Current: jira-tickets-latest, no time filter.
- Use current data view for Lens counts to avoid duplicate tickets.

## 11. Dashboard ES|QL queries

Run each query separately in Discover ES|QL or a supported dashboard visualization.

### Total tickets
```esql
FROM jira-tickets-latest
| STATS Total_Tickets = COUNT(*)
```

### To Do
```esql
FROM jira-tickets-latest
| WHERE jira.ticket_status == "To Do"
| STATS To_Do = COUNT(*)
```

### In Progress
```esql
FROM jira-tickets-latest
| WHERE jira.ticket_status == "In Progress"
| STATS In_Progress = COUNT(*)
```

### Completed
```esql
FROM jira-tickets-latest
| WHERE jira.status_category == "Done"
| STATS Completed = COUNT(*)
```

### Open
```esql
FROM jira-tickets-latest
| WHERE jira.status_category != "Done"
| STATS Open_Tickets = COUNT(*)
```

### Unassigned
```esql
FROM jira-tickets-latest
| WHERE jira.assignee == "Unassigned"
| STATS Unassigned = COUNT(*)
```

### Tickets by status (donut)
```esql
FROM jira-tickets-latest
| STATS Total = COUNT(*) BY Status = jira.ticket_status
| SORT Total DESC
```

### Tickets by priority (bar)
```esql
FROM jira-tickets-latest
| STATS Total = COUNT(*) BY Priority = jira.priority
| SORT Total DESC
```

### Tickets by assignee (bar)
```esql
FROM jira-tickets-latest
| STATS Total = COUNT(*) BY Assignee = jira.assignee
| SORT Total DESC
```

### Tickets by project (bar)
```esql
FROM jira-tickets-latest
| STATS Total = COUNT(*) BY Project = jira.project_name
| SORT Total DESC
```

### Complete ticket table
```esql
FROM jira-tickets-latest
| KEEP jira.ticket_number, jira.ticket_name, jira.ticket_status,
       jira.priority, jira.assignee, jira.project_name,
       jira.created, jira.updated, jira.ticket_url
| RENAME jira.ticket_number AS Ticket_Number,
         jira.ticket_name AS Ticket_Name,
         jira.ticket_status AS Status,
         jira.priority AS Priority,
         jira.assignee AS Assignee,
         jira.project_name AS Project,
         jira.created AS Created_Date,
         jira.updated AS Updated_Date,
         jira.ticket_url AS Ticket_URL
| SORT Ticket_Number ASC
| LIMIT 10000
```

### Lens alternative (KQL filters)

Use count of records on jira-tickets-latest. Apply these filters to separate metric panels:

```kql
jira.ticket_status: "To Do"
```
```kql
jira.ticket_status: "In Progress"
```
```kql
jira.status_category: "Done"
```
```kql
NOT jira.status_category: "Done"
```
```kql
jira.assignee: "Unassigned"
```

Add option-list controls for project, status, priority, assignee and ticket number. To make tickets clickable, edit jira.ticket_number in the current data view, set URL formatter, link template https://cloudbaby318.atlassian.net/browse/{{value}}, label {{value}}. Use a visualization supporting field formatters.

## 12. Troubleshooting commands

```bash
sudo journalctl -u elastic-agent --since "15 minutes ago" --no-pager | grep -iE 'error|timeout|deadline|httpjson|jira'
sudo find /opt/Elastic/Agent/data/ -name "*.ndjson"
sudo elastic-agent inspect | grep -A 10 -B 5 'body.issues'
```

Test the configured Elasticsearch endpoint (replace the host and port):

```bash
curl -v --connect-timeout 10 --max-time 30 "https://YOUR_ELASTICSEARCH_HOST:9200"
```

HTTP 401 can confirm reachability without credentials; check DNS, TLS and firewall if connection fails.

```http
GET _cat/indices/*jira*?v&expand_wildcards=all

GET logs-jira_tickets-default::failures/_search
{
  "size": 1,
  "_source": ["error", "document.source"]
}

GET logs-httpjson.generic-default::failures/_search
{
  "size": 1,
  "sort": [{"@timestamp": "desc"}],
  "_source": ["error", "document.source"]
}

GET _nodes/stats/ingest?filter_path=nodes.*.ingest.pipelines.jira-ticket-pipeline

GET _transform/jira-tickets-latest/_stats
```

Historical failure documents can remain after the fix. Check timestamps and whether new failures continue.

| Observed issue | Root cause | Working fix |
|---|---|---|
| event.dataset constant_keyword mismatch | jira_tickets conflicts with httpjson.generic mapping | Set dataset httpjson.generic |
| Script NullPointerException on summary | Entire issues array sent in one message | Configure response.split on body.issues |
| Agent inspect shows response.transforms | Split configuration entered in the wrong field | Move YAML into Response Split |
| Duplicate ticket counts | Repeated polling | Continuous latest transform |

No index deletion or agent restart was required for the final fix.

## 13. Suggested alerts (not yet configured)

Use the latest index for ticket state and the historical source for collection availability. Example KQL filters:

```kql
jira.priority: ("High" or "Highest" or "Critical") AND NOT jira.status_category: "Done"
```
```kql
jira.assignee: "Unassigned"
```
```kql
jira.updated < now-7d AND NOT jira.status_category: "Done"
```
```kql
jira.created < now-30d AND NOT jira.status_category: "Done"
```

For no-data monitoring, use source documents with jira.ticket_number present over the last 5 minutes; configure a rule that supports alerting when zero documents match. Account for empty projects. Monitor transform health separately.

## 14. Validation and production considerations

- Initial ingestion and latest transform validated with six tickets (four To Do, two In Progress).
- Dashboard, alerting and live status synchronization are implementation guidance, not confirmed deployment results.
- Current request retrieves one page of up to 100 tickets. For larger projects, configure and test nextPageToken pagination, including termination when isLast is true; do not assume all tickets are collected.
- Latest transform does not automatically remove deleted Jira issues or issues that leave the monitored project.
- Define history retention, rate-limit handling, least-privilege access and token rotation before production rollout.
- The custom component template applies to all HTTP JSON generic namespaces; avoid unintentionally modifying unrelated workloads.
- For a new Jira site, update the URL in both Fleet and the ingest pipeline.

## References

- https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issue-search/
- https://www.elastic.co/docs/reference/integrations/httpjson
- https://www.elastic.co/docs/reference/beats/filebeat/filebeat-input-httpjson
- https://www.elastic.co/docs/explore-analyze/transforms
