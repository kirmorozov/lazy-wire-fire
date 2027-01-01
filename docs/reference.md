# Reference

* [Targets](#targets): where actions go
* [Rules](#rules): what fires, rendered how
* [Triggers](#triggers): which changes mark which keys
* [Documents](#documents-from-path-named-columns): how select rows become `doc`
* [Templates](#templates): context, helpers, what to render
* [Reset steps](#reset-steps): when continuity is lost, or on request
* [Status](#status)
* [Security](#security)
* [Examples](#examples)

The tables are created on start in the DSN's schema. Text columns holding lists accept a JSON
array or items separated by commas, spaces or newlines. JSON columns are `TEXT` holding a JSON
object.

## Targets

`lazy_wire_fire_target`

| column | meaning |
|---|---|
| `name` | referenced by rules |
| `kind` | `http` (also `https`), `http.basic` (`vars.username`, `vars.password`), `http.bearer` (`vars.token`), `http.header` (`vars.header`, `vars.value`) (these four can sign their requests: [Webhook signing](#webhook-signing), and put an OAuth 2.0 access token on every action: [OAuth access tokens](#oauth-access-tokens)), `http.s3` (SigV4, below), `sqs` (SigV4, an Amazon
SQS queue, below), `kinesis` (SigV4, an Amazon Kinesis stream, below), `lambda` (SigV4, an Amazon
Lambda function, below), `eventbridge` (SigV4, an Amazon EventBridge event bus, below), `sns`
(SigV4, an Amazon SNS topic, below), `amqp` (an AMQP 0-9-1
broker with publisher confirms, below), `smtp` (an SMTP server, one mail per action, below), `pubsub` (a Google Cloud Pub/Sub topic, below), `kafka` (a broker of the Kafka protocol — Apache Kafka, Redpanda, MSK, Event Hubs — below), `rabbitmq-stream` (a RabbitMQ stream or super stream over the native stream protocol, below), `grpc` (a server of the gRPC protocol, reached over one long-lived bidirectional stream, below), `servicebus` (an Azure Service Bus queue or topic over AMQP 1.0, below), `redis` (`vars.password`, optional `vars.username` for ACLs), `mysql` (also `mariadb`) / `pgsql` (also `postgres`, `postgresql`) (`vars.username`, `vars.password`; [SQL targets](#sql-targets)) |
| `endpoints` | list. http: base URLs `http(s)://host:port[/prefix]` (the prefix is put before every path), or, for the four plain http kinds only, one `env://` / `file://` reference whose value is the whole URL ([secret http endpoints](#secret-http-endpoints)). redis: `host:port/db` or `host:port` (or `redis://…`, `rediss://…` for TLS); `/db` is optional and defaults to database 0. mysql / pgsql: `host:port/database` (the scheme, `mysql://` / `postgres://`, … is optional). `http.s3`: optional, the service URL; derived from `vars` when empty. `sqs`: exactly one: `aws-sqs://[<region>/]<account-id>/<queue-name>`. `kinesis`: exactly one: `aws-kinesis://[<region>/]<stream-name>`. `lambda`: exactly one: `aws-lambda://[<region>/]<function-name>[:<qualifier>]` (the `aws-` URL form, `?endpoint=`, `?invocation=` and the region: below). `eventbridge`: exactly one: `aws-eventbridge://[<region>/]<event-bus-name-or-arn>` (the `aws-` URL form and the region: below). `sns`: exactly one: `aws-sns://[<region>/]<account-id>/<topic-name>` (the `aws-` URL form and the region: below). `amqp`: `amqp(s)://host[:port][/vhost]` (no credentials in the URL). `smtp`: `smtp(s)://host[:port]` (no credentials in the URL, no path or query; port 587 for `smtp://`, 465 for `smtps://`). `pubsub`: exactly one: `gc-pubsub://<project>/<topic>` (`?endpoint=` for the emulator: below). `kafka`: exactly one: `kafka(s)://<broker>[:port][,<broker>[:port]…]/<topic>` (no credentials in the URL: below). `rabbitmq-stream`: exactly one: `rabbitmq-stream://<host>[:port]/[<vhost>/]<stream>` or `rabbitmq-stream+tls://…` (ports 5552 / 5551; no credentials in the URL: below). `servicebus`: exactly one: `sb://<namespace>.servicebus.windows.net/<queue-or-topic>` (no credentials in the URL, TLS on port 5671, the local-broker form: below). `grpc`: exactly one: `grpc(s)://<host>[:port]/<package.Service>/<Method>` (default ports 80 / 443; no credentials, no query string, no fragment and no bracketed IPv6 literal: below). An action goes to every endpoint |
| `tls` | empty (TLS for `https://` / `rediss://` / `amqps://` / `smtps://` / `kafkas://`, verified), `disabled`, `required` (no certificate checks), `verify-ca`, `verify-full`, or `{"mode": "verify-full", "ca": "/path/ca.pem", "server_name": "…"}` — `tls.ca` names a file as a plain path, taken as written, or as its `file:///absolute/path` URL, which is how the rest of the setup spells a file; a CA is not a credential, so it is not confined to `LAZYWF_SECRET_DIRS` (`amqp` takes only `verify-full` / empty / `disabled` on `amqp://`: [below](#amqp-targets); `smtp` takes them all but refuses `disabled` on `smtps://`: [below](#smtp-targets); `kafka` takes them all but refuses `disabled` on `kafkas://` and any `tls.server_name`: [below](#kafka-targets); `rabbitmq-stream` takes only `verify-full` with exactly one `tls.ca` file: [below](#rabbitmq-stream-targets); `servicebus` takes them all but refuses `disabled` on a `servicebus.windows.net` endpoint and any `tls.server_name`: [below](#service-bus-targets); `grpc` takes them all but refuses `disabled` on a `grpcs://` endpoint: [below](#grpc-targets)) |
| `timeout_ms` | per action and endpoint, default 10000; NULL or 0 uses that default |
| `expect` | success criterion: a SQL condition over the response, below |
| `vars` | JSON object: credentials for `kind` and anything templates need (`target.vars`). Credentials never reach templates |

TLS mode names are case-insensitive. In addition to the spellings in the table, `auto`
selects the endpoint's automatic mode; `off`, `false` and `0` mean `disabled`; `insecure`
means `required`; `verify_ca` means `verify-ca`; and `verify_full`, `verify`, `on`, `true`
and `1` mean `verify-full`. In the object form, `ca` may be one path, an array of paths,
or `null` (no CA); a nonempty CA list changes an automatic mode to `verify-full`, subject to
the kind-specific rules below. Unknown keys in the TLS object are ignored after a load-time WARN
naming the target, the `tls` field path, the unknown key and the accepted keys (`mode`, `ca` and
`server_name`); only `mode`, `ca` and `server_name` are read. Open maps such as `vars` are
unrestricted by this check.

**Configuration value types.** For Kafka `vars.sasl` and `vars.compression`, gRPC
`vars.compression`, and TLS object `mode`, `server_name`, and entries in a `ca` array, a present
value of the wrong JSON type is refused at load, naming the setting and the JSON type found. On the
four plain HTTP kinds, the same rule applies to `vars.oauth` and the HMAC signing settings
`vars.sign_header` and `vars.sign_encoding`. JSON `null` remains accepted wherever it already meant unset.

A credential in `vars` is a literal or a reference, and a reference is a URL: `env://NAME`, or
`file:///absolute/path` (trailing newline dropped, read on every use so rotated secrets apply). The
schemes are one registry (`env` and `file`, both in `src/secrets.rs`), so a value of any other
scheme is the literal it has always been — and a field that takes a reference refuses it by name,
naming the two schemes it does take. `file://` is RFC 8089: its authority is empty (hence the three
slashes) or `localhost`, which name the same file, and the bytes after it are the path taken as
written — nothing is percent-decoded, so no escape language enters the table. The 0.3.0 spellings,
`env:NAME` and `file:/path`, are refused at load and the error names the field and the spelling to
write ([Upgrading to 0.4.0](../README.md#upgrading-to-040)). References are recommended when other
users can read the database. **Since 0.3.0 the fields whose value is the target's password, token
or key accept a reference only** — a nonempty literal is refused at load, naming the field (the
one table is `Kind::secret_ref_fields`, enforced in `TargetDef::from_row`): `vars.password` of `http.basic`,
`redis`, `mysql`, `pgsql`, `amqp`, `smtp`, `kafka` and `rabbitmq-stream`, `vars.token` of
`http.bearer` and `grpc`, `vars.value` of `http.header`, and `vars.key` with `vars.password` of
`servicebus`; the AWS kinds take `vars.access_key_ref`, `vars.secret_key_ref` and
`vars.session_token_ref` and `pubsub` `vars.credentials_ref` (these were references-only before
0.3.0), and so are the oauth option's `vars.credentials_ref`, `vars.client_secret_ref` and
`vars.signing_key_ref` ([OAuth access tokens](#oauth-access-tokens)). For `http.basic`
(`vars.password`), `http.bearer` (`vars.token`) and `http.header` (`vars.value`), an empty
string is a deliberate exception: it is accepted as a present empty credential, and a
reference that resolves to the empty string is valid too. The exception is for those three
required plain-HTTP fields; `amqp`, for example, still refuses an empty required `vars.password`.
Names and identifiers are not secrets and a literal is fine for them (`vars.username`,
`vars.header`, `vars.client_id`, `vars.key_name`). References resolve for `vars.username` and
`vars.client_id` where the kind uses them; `vars.header` and `vars.key_name` are used literally,
so write the actual
header name or authorization-rule name rather than an `env://` or `file://` value. For the four
plain http kinds an `endpoints` entry may be a reference too, and there it is the **whole** URL —
for an incoming webhook the URL below the host *is* the credential:
[secret http endpoints](#secret-http-endpoints). Every other kind refuses a reference endpoint at
load: it takes its address in plain text and
keeps its credentials in `vars`.

**Target error text is scrubbed before it is shown.** Every target error, per-item refusal or
retry reason, the target-originated text in the rule's `last_error`, and the dead-letter event's
`reason` passes through the target's common scrub. It removes resolved credential/reference values,
a secret HTTP endpoint's path and query (including their components), and OAuth or Pub/Sub access
tokens. Values shorter than four bytes are left unchanged. HTTP request-parse errors name the
request or header line number and the failing part, never the line's contents. A credential literal
that looks like a URL is refused with the field and scheme only; its value is not quoted. The
dead-letter record's `key` is the separate exception: for a trigger key it is whatever the rule's
key template renders, while `keys_sql`, snapshot and stray keys come from those configured sources.
A template that renders a whole row puts that row in the key.

**Order.** What lazywf promises is order per key and nothing else: a key's later state is never
sent before its earlier one (each rule has one lane — one flush or reset batch at a time — and a key
marked again while its action is in flight fires again afterwards), and a repeat of a key carries the
state its select reads at that moment. Between different keys there is no order at all — not inside
one flush, not across flushes, not after a retry or a restart; two rules on one target are
independent of each other. A kind whose service reorders on its own says so in its section below
(EventBridge never keeps order; a standard SQS queue or SNS topic reorders too).

**`http.s3`**: `vars.bucket`, `vars.region`, optional `vars.endpoint` (MinIO, R2, …),
`vars.path_style` (default false: virtual-hosted, `bucket.host`), `vars.access_key_ref`,
`vars.secret_key_ref`, optional `vars.session_token_ref` ([AWS credentials](#aws-credentials)).
The template renders paths inside the bucket (`PUT /products/1.json`); the tool adds `Host`,
`x-amz-date`, `x-amz-content-sha256`, `Authorization` (and `x-amz-security-token`), and the
bucket for path style.

**`sqs`**: the endpoint is the queue, as `aws-sqs://[<region>/]<account-id>/<queue-name>` (the
`aws-` URL form: below), and one action is one `SendMessageBatch` request to the service root
(`POST /`): the template names the action (`X-Amz-Target: AmazonSQS.SendMessageBatch`) and the
queue in the body (`QueueUrl`, from `{{json endpoint.url}}` — the queue URL built from the
address). `vars.access_key_ref`, `vars.secret_key_ref` (a pair) and optional
`vars.session_token_ref` must be references, and without them the [AWS credentials](#aws-credentials)
default chain is used; the tool signs the request SigV4 for service `sqs` (adds `Host`,
`x-amz-date`, `x-amz-content-sha256`, `Authorization`, and `x-amz-security-token` with a session
token). One entry per key, the answer per entry: [below](#sqs-targets).

**`kinesis`**: the endpoint is the stream, as `aws-kinesis://[<region>/]<stream-name>` (the
`aws-` URL form: below). One action is one `PutRecords` request to the service root (`POST /`):
the template names the action (`X-Amz-Target: Kinesis_20131202.PutRecords`) and the stream in
the body (`StreamName`, from `{{json endpoint.stream}}`). `vars.access_key_ref`,
`vars.secret_key_ref` (a pair) and optional `vars.session_token_ref` must be references, and
without them the [AWS credentials](#aws-credentials) default chain is used; the tool signs the
request SigV4 for service `kinesis` (adds `Host`, `x-amz-date`, `x-amz-content-sha256`,
`Authorization`, and `x-amz-security-token` with a session token). One record per key, the
answer per record: [below](#kinesis-targets).

**`lambda`**: the endpoint is the function, as
`aws-lambda://[<region>/]<function-name>[:<qualifier>]` (`?invocation=sync|event`, the `aws-`
URL form: below). One action is one `Invoke`: the template renders the payload only (the request
body); the tool writes the request (`POST /2015-03-31/functions/<function>/invocations`,
`X-Amz-Invocation-Type`), signs it SigV4 for service `lambda` and sends it. Credentials as
`sqs` and `kinesis`: [AWS credentials](#aws-credentials). One invocation per action, the answer
per item when the function lists `batchItemFailures`: [below](#lambda-targets).

**`eventbridge`**: the endpoint is the event bus, as
`aws-eventbridge://[<region>/]<event-bus-name-or-arn>` (the bus a name or its ARN, which names
its own region; the `aws-` URL form: below). One action is one `PutEvents` request to the service
root (`POST /`): the template names the action (`X-Amz-Target: AWSEvents.PutEvents`) and lists
the entries in the body, one per key. Credentials as `sqs`, `kinesis` and `lambda`:
[AWS credentials](#aws-credentials). The tool signs the request SigV4 for service `events`. The
answer per entry: [below](#eventbridge-targets).

**`sns`**: the endpoint is the topic, as
`aws-sns://[<region>/]<account-id>/<topic-name>` (the `aws-` URL form: below). One action is one
`PublishBatch` request to the service root (`POST /`, the query protocol: a form-encoded
`Action=PublishBatch` body): the template renders the whole request and names the topic by its
ARN (`{{json endpoint.topic_arn}}`). Credentials as `sqs`, `kinesis`, `lambda` and
`eventbridge`: [AWS credentials](#aws-credentials). The tool signs the request SigV4 for service
`sns`. The answer per entry: [below](#sns-targets).

**`pubsub`**: the endpoint is the topic, as `gc-pubsub://<project>/<topic>` (`?endpoint=` for
the emulator, below). Credentials: `vars.credentials_ref`, a reference to a service-account key
(never a literal), else [Application Default Credentials](#pubsub-targets). One action is one
`topics.publish` request, rendered by the template: [below](#pubsub-targets).

**`amqp`**: the endpoint is `amqp(s)://host[:port][/vhost]` (default ports 5672 / 5671; the
vhost is the path, `/` the default vhost), without credentials: `vars.username` (a reference or
a literal) and `vars.password` (a reference only — the target's credential), resolved on each
connect. One message per action with a publisher confirm: [below](#amqp-targets).

**`smtp`**: the endpoint is `smtp(s)://host[:port]` (default ports 587 / 465), without
credentials: `vars.username` (a reference or a literal) and `vars.password` (a reference only —
the target's credential), resolved on each connect, or no credentials at all for an anonymous
session. One mail per action, the server's reply the answer: [below](#smtp-targets).

**`kafka`**: the endpoint is one broker set and the topic it writes to, as
`kafka(s)://<broker>[:port][,<broker>[:port]…]/<topic>` (default ports 9092 / 9093; `kafkas://`
is TLS), without credentials: `vars.sasl` (`plain`, `scram-sha-256` / `scram_sha_256`, or
`scram-sha-512` / `scram_sha_512`) with `vars.username` (a reference or a literal) and
`vars.password` (a reference, never a literal),
or no SASL at all for an anonymous connection. One action is one produce of a batch of records,
record *i* answered by key *i*: [below](#kafka-targets).

**`rabbitmq-stream`**: the endpoint is the RabbitMQ stream or super stream its batches go to,
as `rabbitmq-stream://<host>[:port]/[<vhost>/]<stream>` or `rabbitmq-stream+tls://…` for TLS
(default ports 5552 / 5551), without credentials: `vars.username` (a reference or a literal,
as `amqp` takes it) and `vars.password` (a reference, never a literal) are the SASL PLAIN
account the stream protocol always asks for. One action is one publish batch of records,
record *i* answered by key *i*: [below](#rabbitmq-stream-targets).

**`servicebus`**: the endpoint is the queue or topic, as
`sb://<namespace>.servicebus.windows.net/<queue-or-topic>` (exactly one, AMQP 1.0 over TLS on
port 5671, no credentials in the URL). Credentials are one SAS rule: `vars.key_name` with
`vars.key` (a reference, never a literal), put to the connection's `$cbs` node; Microsoft Entra
ID is not supported. One action is one batch of messages, a disposition awaited for every
message, message *i* answered by key *i*: [below](#service-bus-targets).

**`grpc`**: the endpoint is the method to call, as
`grpc(s)://<host>[:port]/<package.Service>/<Method>` (exactly one, default ports 80 / 443, no
credentials in the URL). The schema is a protobuf
descriptor set the target names: `vars.descriptor_set` (a `file://` reference) with `vars.item_type`
(the message a document becomes), both required. One action is one `lazywf.v1.Envelope` of items
written onto the target's one long-lived bidirectional stream, the server's acknowledgements
answering it item by item: [below](#grpc-targets).

**The `aws-sqs://`, `aws-kinesis://`, `aws-lambda://`, `aws-eventbridge://` and `aws-sns://` URL
form** (the `endpoints` of the kinds `sqs`, `kinesis`, `lambda`, `eventbridge` and `sns`, and of
no other kind):

* `sqs`: `aws-sqs://[<region>/]<account-id>/<queue-name>` — the account id is twelve digits, the
  queue name 1 to 80 letters, digits, `-` or `_`, optionally ending in `.fifo` (a FIFO queue).
* `kinesis`: `aws-kinesis://[<region>/]<stream-name>` — the stream name is 1 to 128 letters,
  digits, `-`, `_` or `.`.
* `lambda`: `aws-lambda://[<region>/]<function-name>[:<qualifier>]` — the function name is 1 to
  64 letters, digits, `-`, `_` or `.` (a function ARN does not fit the form and is refused); the
  qualifier is a version or an alias (letters, digits, `-`, `_`), `$LATEST` or
  `$LATEST.PUBLISHED`. `?invocation=sync` (the default: the answer is the function's result) or
  `?invocation=event` (queued; answered 202 before the function runs), once each.
* `eventbridge`: `aws-eventbridge://[<region>/]<event-bus>` — the event bus is a name (1 to 256
  letters, digits, `-`, `_` or `.`) or its ARN
  (`arn:<partition>:events:<region>:<account-id>:event-bus/<name>`, the partition `aws`,
  `aws-cn` or `aws-us-gov`, the account id twelve digits). An ARN names its own region and is
  written alone: a region in front of it is refused, naming the reason.
* `sns`: `aws-sns://[<region>/]<account-id>/<topic-name>` — the account id is twelve digits, the
  topic name 1 to 256 letters, digits, `-` or `_`, optionally ending in `.fifo` (a FIFO topic).
* The region comes from the URL when the URL gives one; otherwise from the AWS default settings:
  `AWS_REGION`, then `AWS_DEFAULT_REGION`, then `region` in the shared config file's profile
  (`AWS_CONFIG_FILE`, default `~/.aws/config`; the profile is `AWS_PROFILE`, default
  `default`). When none of these gives a region, the target does not load (the error names both
  ways to set one). `vars.region` is refused by the five kinds (`vars.stream_name` and
  `vars.stream_arn` by `kinesis`, `vars.event_bus_name` and `vars.event_bus_arn` by
  `eventbridge`, `vars.account_id`, `vars.topic_name` and `vars.topic_arn` by `sns`); `http.s3`
  is unchanged and still takes `vars.region`.
* `?endpoint=http(s)://host:port` (the only other query parameter, once, no path) sends the
  request to that address instead of the regional one — an emulator or a VPC endpoint. The
  signing still uses the region and the service name; for `sqs`, `endpoint.url` is the queue URL
  built from that address.
* Credentials never go in the URL: a `user:password@` in it is a load error, as is a scheme that
  does not match the kind (`https://` for `sqs` or `kinesis`, `aws-kinesis://` for `sqs`, an
  `aws-` URL for any other kind); each refusal names the expected form.

The same rules, minus the region in the URL, hold for `pubsub`'s `gc-pubsub://` endpoint: no
userinfo, and a `gc-pubsub://` URL is for `kind pubsub` only (and `pubsub` takes only that
scheme); `?endpoint=` there is the only query parameter.

`servicebus`'s `sb://` endpoint follows the same rules with no query parameter at all: no
userinfo, no query string and no fragment, and a `sb://` URL is for `kind servicebus` only (and
`servicebus` takes only that scheme).

`grpc`'s `grpc(s)://` endpoint follows them too — no userinfo, no query string, no fragment, no
bracketed IPv6 literal — and a `grpc://` or `grpcs://` URL is for `kind grpc` only (and `grpc`
takes only those two schemes); each refusal names the expected form.

### Secret http endpoints

For the four plain http kinds (`http`, `http.basic`, `http.bearer`, `http.header`) an entry of
`endpoints` may itself be a reference — `env://NAME` or `file:///absolute/path` — whose value is
the **whole** http(s) URL. It is for an incoming webhook whose path or query *is* the credential
(Slack, Microsoft Teams Workflows, Google Chat, Discord), where keeping the origin in `endpoints`
and putting the secret path in the template leaves the credential in a plain column that anyone who
can read the rule table can see. No other kind takes a reference endpoint: it names its address in
plain text and keeps its secrets in `vars`, so a reference there would only hide the address.

* **The value is a full URL**: `http://host/…` or `https://host/…`. Userinfo
  (`https://user:pass@host/x`) is a load error — a credential belongs in the target's `vars`, and
  here it would be a second secret; so are a fragment, a space or a control character in the path
  or query, and a host or port that does not parse. A refusal names the reference and never the
  value it holds.
* **Confined like any other secret reference**: the file must resolve (symlinks followed) inside
  `LAZYWF_SECRET_DIRS` (default `/run/secrets:/var/run/secrets`) and `env://` may not name a
  `LAZYWF_*` variable ([Security](#security)).
* **Resolved on every request**, so rewriting the file *is* the rotation: the next request uses
  the new URL, with no reload and no restart, and the value is not kept between requests (the
  keep-alive pool is keyed by the origin, never by the URL).
* **Endpoint context and target error text keep the secret path and query out**: `endpoint.url` and
  the template's `endpoint.*` show the scheme, the host, the port and an ellipsis —
  `https://hooks.example.test/…`. `endpoint.host` and `endpoint.port` are the origin's. The common
  scrub above also covers this endpoint's resolved path and query in every target error, per-item
  reason, the target-originated text in `last_error` and dead-letter `reason`, with the same
  OAuth/Pub/Sub token coverage and four-byte minimum. The path and query reach only the bytes of the
  request line, written as they are sent.
* **`LAZYWF_ALLOWED_HOSTS` checks the resolved host** of every request, not the reference
  ([Security](#security)): a rewritten file cannot move a target to a host the operator did not
  allow, and such a host is refused, not waited out.
* **How the request line is made**: `POST /` asks for the endpoint itself, so the URL is called
  exactly as given, with no stray trailing slash; any other target goes *below* the endpoint's
  path (`/media/1.png` on `https://hooks.example.test/hooks/a` is requested as
  `/hooks/a/media/1.png`); the endpoint's query comes last, joined with `&` to a query the
  template wrote; `*` stays `*`. The endpoint's path is no prefix: a base URL's `/prefix` is put
  in front of every path, whereas here the path belongs to the request line.

So the recommended form of an incoming webhook is `endpoints = 'file:///run/secrets/slack_webhook'`,
the file holding `https://hooks.example.test/services/T00000000/B00000000/PLACEHOLDER-TOKEN`, and
`POST / HTTP/1.1` in the template ([the Slack recipe](recipes.md#slack-post-to-a-channel),
[Teams](recipes-apps.md#microsoft-teams-post-to-a-channel) and
[Google Chat](recipes-apps.md#google-chat-post-to-a-space), and among the automation hubs
[Zapier](recipes-apps.md#zapier-trigger-a-zap-from-a-catch-hook) and
[Power Automate](recipes-apps.md#microsoft-power-automate-run-an-instant-cloud-flow)).

### AWS credentials

The kinds `http.s3`, `sqs`, `kinesis`, `lambda`, `eventbridge` and `sns` sign their requests
SigV4 with one of two sources, chosen per target:

* **References in the target's `vars`**: `vars.access_key_ref` and `vars.secret_key_ref` (together;
  `vars.session_token_ref` optional). They must be references (`env://NAME` or
  `file:///absolute/path`, the `file://` rule of `LAZYWF_SECRET_DIRS`), never literals, and they
  are read on every use — a rotated mounted secret file applies at the next request, without a
  restart.
* **The default credentials chain**, when the target gives no references. It is tried in this
  order; the first source that yields credentials wins:

  | # | source | settings |
  |---|---|---|
  | 1 | environment | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` (optional) |
  | 2 | shared credentials and config files | `AWS_SHARED_CREDENTIALS_FILE` (default `~/.aws/credentials`) and `AWS_CONFIG_FILE` (default `~/.aws/config`), profile `AWS_PROFILE` (default `default`); an assume-role profile (`role_arn` with `source_profile`) is followed |
  | 3 | web identity (for example EKS IRSA) | `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`; the role is assumed through STS |
  | 4 | container credentials (for example ECS, EKS Pod Identity) | `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or `AWS_CONTAINER_CREDENTIALS_FULL_URI`, with `AWS_CONTAINER_AUTHORIZATION_TOKEN` or `…_TOKEN_FILE` |
  | 5 | EC2 instance metadata (IMDSv2) | off with `AWS_EC2_METADATA_DISABLED=true` |

  `credential_process` and SSO profiles are not part of this build (compiled out). Temporary
  credentials are fetched again five minutes before they expire. When no source yields
  credentials, the first request fails: `no AWS credentials: set access_key_ref /
  secret_key_ref in the target's vars, or provide them through the environment (tried: …)`.

The chain's own TLS calls (the STS call of web identity) trust the system's root CAs, not the
Mozilla roots lazywf's own HTTP client uses; the instance-metadata and container-credentials
calls are plain HTTP to link-local or task addresses and need none. The published image's
distroless base ships the CA bundle; a custom runtime image needs one for web identity. The region of the chain's own calls (the STS call of web identity) is `AWS_REGION`, then
`AWS_DEFAULT_REGION`, then the target's region; with none of these, the profile's. The signing
region is always the target's.

**`expect`**: a SQL condition the source database evaluates over the response, as the row `r`
of a derived table (`SELECT 1 FROM (SELECT … ) AS r WHERE (<expect>)`). The action succeeded
when it returns the row. It is MySQL / MariaDB SQL: operators, `JSON_*` functions, `CASE`, …

| column | http | redis | amqp | smtp | lambda | pubsub | mysql / pgsql |
|---|---|---|---|---|---|---|---|
| `status` | status code | NULL | 200 on an ack, 312 on a return | the reply code | 200 on a sync answer, 202 on an event | status code | NULL |
| `headers` | JSON object, names in lower case (repeated headers joined with `, `) | NULL | NULL | NULL | JSON object | JSON object | NULL |
| `body` | the body when it is JSON, else NULL | the reply as JSON | the return as JSON | NULL | the function's result, when it is JSON | the publish answer, when it is JSON | NULL |
| `text` | the body as text | a string or integer reply as text, else NULL | `ack`, `return` or `nack` | the reply as text | the result as text | the answer as text | NULL |
| `affected_rows` | NULL | NULL | NULL | NULL | NULL | NULL | rows the statement changed |

* Empty: http needs a 2xx status, redis any reply but an error, amqp an ack, smtp an accepted
  (2xx) reply, lambda a 200 without a function error (an event is met on its 202), pubsub a 2xx
  whose `messageIds` reach every message, a SQL target a statement that ran. A condition that
  does not name `status` keeps the 2xx rule; one that does replaces it.
* Redis error replies always fail. An unmet condition on an http 5xx, 408 or 429 is transient
  (retried); on any other answer it is a refusal.
* For `sqs`, the answer of one `SendMessageBatch` names its entries, so `expect` runs once per
  entry: `status` is the request's HTTP status and `body` is the entry's own JSON (its record in
  `Successful`). An entry whose `expect` is not met is refused on its own.
* For `kinesis`, the answer of one `PutRecords` gives its records in request order, so `expect`
  runs once per record: `status` is the request's HTTP status and `body` is the record's own
  JSON. A record whose `expect` is not met is refused on its own.
* For `amqp`, `expect` is a condition over the broker's confirm ([the rows](#amqp-targets)): an
  ack with an unmet condition is refused on its own; a returned message (312) is refused and a
  nack is transient, whatever the condition says.
* For `smtp`, `expect` is a condition over the server's reply ([the rows](#smtp-targets)): the
  reply code as `status`, the reply as `text`. Only an accepted message (a 2xx after the data)
  is judged, and an unmet condition refuses it on its own; a 4xx is transient and a 5xx is
  refused whatever the condition says.
* For `lambda`, a synchronous invocation's `expect` runs over the result (`body` the result,
  `status` 200); a function error (`X-Amz-Function-Error`) refuses the invocation whatever the
  condition says, and an event invocation is met on its 202 with no `expect`
  ([below](#lambda-targets)).
* For `pubsub`, `expect` runs over the whole publish answer (`status`, `headers`, `body` the
  `{"messageIds": […]}` object); the outcome is whole-action ([below](#pubsub-targets)).
* For `kafka`, the produce answer maps per partition onto that partition's records, so `expect`
  runs once per record: `body` is the record's `{"topic": …, "partition": …, "offset": …}`
  object, the other columns NULL. A record whose `expect` is not met is refused on its own.
* For `rabbitmq-stream`, the publish answer of the batch is per record, so `expect` runs once
  per record: `body` is the record's `{"stream": …, "publishing_id": …}` object (the partition
  stream of a super stream), `status` 200, the other columns NULL. A record whose `expect` is
  not met is refused on its own.
* For `grpc`, `expect` runs over each acknowledged item: `status` 200, `text` `ok` and `body` the
  acknowledgement's `{"seq", "hash", "status", "reason"}` JSON. An item whose `expect` is not met
  refuses its own key and only that key; a `REFUSED` or `RETRY` acknowledgement never asks
  `expect` ([below](#grpc-targets)).
* For `eventbridge`, the answer of one `PutEvents` gives its entries in request order, so
  `expect` runs once per entry: `status` is the request's HTTP status and `body` is the entry's
  own JSON (its `EventId`, or its `ErrorCode` and `ErrorMessage`). An entry whose `expect` is
  not met is refused on its own.
* For `sns`, the answer of one `PublishBatch` names its entries by their `Id` (what the
  template wrote there: the key's index in the batch, from 0), so `expect` runs once per
  entry: `status` is the request's HTTP status and `body` is the entry's own JSON (its
  `MessageId`, or its `Code`, `Message` and `SenderFault`). An entry whose `expect` is not
  met is refused on its own.
* On `http.s3`, `sqs`, `kinesis`, `lambda`, `eventbridge` and `sns`, an error answer is
  transient when its code (the `x-amzn-errortype` header, else the body's `__type`, else — on
  `sns`, whose answer is the query protocol's XML — its error document's `<Code>`) is
  `ThrottlingException`, `RequestThrottled`, `ProvisionedThroughputExceededException`,
  `ServiceUnavailable` or `InternalFailure` — plus, on `sns`, `InternalError` and
  `KMSThrottling` — whatever the status (AWS JSON errors come as HTTP 400); every other error
  code is a refusal.
* Comparisons follow SQL: NULL is not met (a missing JSON field gives NULL), text compares in
  the connection's collation. `JSON_VALUE` of a JSON boolean differs between MySQL (`true`) and
  MariaDB (`1`); `JSON_CONTAINS` and `JSON_UNQUOTE(JSON_EXTRACT(…))` behave alike on both.
* Checked when rules load (run once against an empty answer), so syntax errors, unknown columns
  and (on MySQL) invalid JSON paths show up as the rule's error (log, `/status`, and
  `last_error` once it fires). A condition that cannot be evaluated
  later (the database unreachable) is a transient failure, never a refusal.
* Only the columns the condition names are sent. A condition that reads nothing but `r` (no
  subquery, variable or function outside the `JSON_*` and common string / number functions) is
  cached per distinct answer up to 1 KB, so repeated answers cost no query.

| target | `expect` |
|---|---|
| search `_bulk` | `JSON_CONTAINS(body, 'false', '$.errors')` |
| search `_bulk` (per item with `vars.batch_items` and `vars.batch_item_status`) | `status BETWEEN 200 AND 299 OR (status = 404 AND JSON_CONTAINS_PATH(body, 'one', '$.delete'))` |
| S3 `PUT` / `DELETE` | `status IN (200, 204)` |
| SQS `SendMessageBatch` (per entry) | `JSON_EXTRACT(body, '$.MessageId') IS NOT NULL` |
| Kinesis `PutRecords` (per record) | `JSON_EXTRACT(body, '$.SequenceNumber') IS NOT NULL` |
| an AMQP publish (an ack) | `status = 200 AND text = 'ack'` |
| an SMTP mail (the server accepted it) | `status = 250` |
| a Lambda invoke (the result names the stored id) | `JSON_EXTRACT(body, '$.id') IS NOT NULL` |
| a Pub/Sub publish (at least one message id) | `JSON_LENGTH(JSON_EXTRACT(body, '$.messageIds')) > 0` |
| a Kafka produce (per record, the offset answered) | `JSON_EXTRACT(body, '$.offset') IS NOT NULL` |
| a RabbitMQ stream publish (per record, the publish stored) | `JSON_EXTRACT(body, '$.publishing_id') IS NOT NULL` |
| a gRPC item (per item, the server took it) | `status = 200 AND JSON_UNQUOTE(JSON_EXTRACT(body, '$.status')) = 'OK'` |
| an EventBridge entry (per entry, the event stored) | `JSON_EXTRACT(body, '$.EventId') IS NOT NULL` |
| an SNS entry (per entry, the message stored) | `JSON_EXTRACT(body, '$.MessageId') IS NOT NULL` |
| a webhook where a 404 is fine | `status BETWEEN 200 AND 299 OR status = 404` |
| an API that answers 200 with a state | `JSON_UNQUOTE(JSON_EXTRACT(body, '$.state')) = 'stored'` |
| a header | `JSON_UNQUOTE(JSON_EXTRACT(headers, '$."x-ack"')) = 'yes'` |
| redis `SET` | `text = 'OK'` |
| SQL targets | `affected_rows > 0` |

### HTTP batch responses

The plain HTTP kinds `http` (including the `https` alias), `http.basic`, `http.bearer`, and
`http.header` accept two optional target variables for positional per-item batch results:

| `vars` | meaning |
|---|---|
| `vars.batch_items` | JSON Pointer string selecting the array in the outer HTTP response, such as `/items` |
| `vars.batch_item_status` | JSON Pointer string or a non-empty array of pointer strings within each array element; the first pointer that resolves supplies the item's integer HTTP status |

`vars.batch_items` must be a string. `vars.batch_item_status` must be a pointer string or a
non-empty array of pointer strings. The pointers are tried in order for each item, and the first
one that resolves supplies its status. The array form lets one bulk response use action-specific
objects such as `{"update":{...}}` and `{"delete":{...}}`, so one target can handle items keyed by
different actions. If none of the pointers resolves for an item, the whole answer fails and
confirms none of its items. Both variables must be supplied together. Wrong types, an empty status
array, an unpaired variable, or invalid JSON Pointer syntax is refused when the target loads;
either variable on any other kind is also a load error naming the variable and the kinds that
accept it. JSON Pointer escaping follows RFC 6901 (`~0` for `~` and `~1` for `/`).
With neither variable, the existing whole-action HTTP behavior is unchanged. A keyless `once`
action also keeps that behavior when the pair is set.

For a keyed batch with both variables set, the outer HTTP response must be 2xx for per-item
parsing; otherwise the ordinary whole-request HTTP error handling applies. The selected array must
contain exactly one object per request key, in request order: item *i* answers request item *i*,
and the API must answer items in request order. For a 2xx outer response in this mode, the
top-level `errors` member is not a whole-action verdict.

During per-item parsing, all structural checks are completed before any item is judged. Bad JSON,
the `batch_items` pointer not selecting a value, a selected value that is not an array, an array
length different from the number of keys, a non-object item, or a missing, non-numeric, non-integer,
or out-of-range (`100` through `599`) item status makes the whole request transient and confirms
none of its items. Thus these structural errors cannot confirm a prefix of the batch.

Item statuses 408, 429, and 5xx are transient and are retried without a strike, whatever `expect`
says. Every other item is judged by the target's `expect`, with that item's JSON as `body`, its
status as `status`, and the outer response's headers as `headers`: a met condition confirms the
item and an unmet condition refuses it. With no `expect`, only 2xx is ok; every other non-transient
status is refused. An `expect` that does not name `status` still refuses a non-2xx item. To accept
an idempotent delete, include the status explicitly, for example
`status BETWEEN 200 AND 299 OR (status = 404 AND JSON_CONTAINS_PATH(body, 'one', '$.delete'))`.
The 404 acceptance is limited to delete items because `body` is the item JSON (for example
`{"delete":{...}}`) and the `JSON_CONTAINS_PATH` check requires `$.delete`; an update or index 404
stays a refusal. An `expect` evaluation error makes that item and every later item transient; items
already judged keep their verdicts.

Only keys that were not confirmed and remain retryable are sent again; confirmed keys are not sent
again. In this mode, a whole-envelope `expect` such as one on `$.errors` must be rewritten per
item: the verdict uses each non-transient item's JSON as `body` and its status as `status`, not the
outer envelope.

### Webhook signing

The four plain http kinds (`http`, `http.basic`, `http.bearer`, `http.header`) can sign the
requests they send, so the receiver can tell they came from lazywf and that nothing in them
changed. Signing is settings in the target's `vars`, applied after the template is rendered and
after the kind's authentication headers, over the exact body the request sends — the bytes the
receiver reads (a stray-cleanup listing of these kinds is signed too):

| `vars` | meaning |
|---|---|
| `vars.sign` | `standard` or `hmac`: the scheme, below. The setting that turns signing on; a signing setting without it is a load error naming the setting |
| `vars.sign_secret_ref` | the signing secret: a reference only (`env://NAME` or `file:///absolute/path`), never a literal, resolved on every request like the other credentials |
| `vars.sign_header` | `hmac` only: the header that carries the signature, `X-Signature-256` by default |
| `vars.sign_encoding` | `hmac` only: `hex` (the default) or `base64`, the form of the digest |
| `vars.sign_prefix` | `hmac` only: the text before the digest, `sha256=` by default |

* **`standard`** — [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md),
  its symmetric scheme: the tool adds `Webhook-Id` (unique per request: the target's name and a
  counter), `Webhook-Timestamp` (Unix seconds) and `Webhook-Signature: v1,<base64>`, the base64
  HMAC-SHA256 of `<id>.<timestamp>.<body>`. The secret is the spec's `whsec_` form and the key is
  its base64 part; a secret without the prefix, that is not base64, or whose key is empty fails
  when the request is signed, naming the setting (the secret is a reference, so its content is
  known only then).
* **`hmac`** — one header (`vars.sign_header`) with `vars.sign_prefix` and the HMAC-SHA256 of the
  body in `vars.sign_encoding`, keyed by the secret's own bytes: with the defaults the
  GitHub-style `X-Signature-256: sha256=<hex>`.
* Everything else is checked at load and names the setting: an unknown scheme, a missing or
  literal `sign_secret_ref`, a signing setting without `vars.sign`, a header name that is not a
  header name, an encoding that is neither `hex` nor `base64`, a `sign_prefix` that is not a
  string, and the three `hmac`-only settings on `standard` (that scheme fixes its headers).
* A signing setting on any other kind — `http.s3`, `sqs`, `kinesis`, `lambda`, `eventbridge`,
  `sns`, `pubsub`, `kafka`, `rabbitmq-stream`, `grpc`, `amqp`, `smtp`, `redis`, `mysql`, `pgsql` —
  is a load error too:
  `http.s3` signs SigV4 and the queue kinds their own protocols, so the setting would point at
  nothing.
* The secret is a credential of the kind: it stays out of the template context (`target.vars`
  holds the scheme and the header form, not the secret) and out of the logs
  ([security](#security)).

### OAuth access tokens

The four plain http kinds (`http`, `http.basic`, `http.bearer`, `http.header`) can send an
OAuth 2.0 access token: `vars.oauth` selects the grant and the tool puts
`Authorization: Bearer <token>` on every action of the target (a stray-cleanup listing of these
kinds carries it too). Signing and tokens combine: signing proves the payload's origin to the
receiver and the token authorises lazywf at the endpoint — the token header goes on where the
kind's credential header goes, and the signature is still written last, over the exact body.

| `vars` | meaning |
|---|---|
| `vars.oauth` | `google`, `client_credentials` or `jwt_bearer`: the grant. The setting that turns tokens on; an oauth setting without it is a load error naming the setting, and an unknown grant names itself |
| `vars.credentials_ref` | `google` only: the service-account key JSON: a reference only (`env://NAME` or `file:///absolute/path`), never a literal, read on every use; when the target names none, Application Default Credentials |
| `vars.token_url` | `client_credentials` and `jwt_bearer`: the token endpoint: https, plain http only on loopback, no userinfo, and its host must pass the operator's allow-list |
| `vars.client_id` | `client_credentials`: the client identifier (a literal or a reference, as `http.basic` takes its username); `jwt_bearer`: the assertion's `iss` |
| `vars.client_secret_ref` | `client_credentials` only: the client secret: a reference only, never a literal |
| `vars.subject` | `jwt_bearer` only: the assertion's `sub`: the user the token acts for (an identifier: literal or reference) |
| `vars.audience` | `jwt_bearer` only: the assertion's `aud`: required (the login host for Salesforce) |
| `vars.signing_key_ref` | `jwt_bearer` only: the RSA private key that signs the assertion: a reference only, PEM, PKCS#8 or PKCS#1 |
| `vars.scope` | any grant, optional: the scope to request at the token endpoint (split on spaces for `google`, sent as one `scope=` form field otherwise) |

* **`google`** — a Google service-account token through the same path `pubsub` uses: the key
  reference is re-read on every use, Application Default Credentials serve when the target names
  none, and `vars.scope` asks for the scopes (without it the library's own default, as `pubsub`
  uses today). The library reports Google no lifetime to the tool, so the tool assumes the usual
  hour and replaces the token five minutes before that.
* **`client_credentials`** — RFC 6749 §4.4 over the target's own http client: the tool POSTs
  `grant_type=client_credentials` (plus `scope=` when set, percent-encoded locally) to
  `vars.token_url`, authenticating the client with HTTP Basic — RFC 6749 §2.3.1, which every
  server is required to support: the id and the secret are each form-encoded before the colon and
  the whole, so the secret never sits in the body.
* **`jwt_bearer`** — RFC 7523 §2.1 (the flow Salesforce documents for server-to-server auth):
  the tool signs `{"iss": client_id, "sub": subject, "aud": audience, "iat": now, "exp":
  now + 180 s}` RS256 with the key behind `vars.signing_key_ref` and POSTs it to `vars.token_url`
  as `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion=…` (plus `scope=` when
  set). The assertion identifies the client, so the token request carries no client
  authentication — no `Authorization` header goes to the token endpoint.
* **Everything else is checked at load and every refusal names its setting**: a literal where a
  reference belongs (`credentials_ref`, `client_secret_ref`, `signing_key_ref`), a `token_url`
  that is not https off loopback, carries userinfo, or names a host the allow-list refuses, the
  settings of one grant on another grant (and any oauth setting without `vars.oauth`), and an
  oauth setting on any other kind — `http.s3`, the AWS kinds and the queue kinds authenticate
  their own way (`pubsub` keeps its own `credentials_ref`, which stays legal on that kind). A
  second source of `Authorization` is refused too, naming both: `http.basic` (its Basic header),
  `http.bearer` (its Bearer header), `http.header` whose `vars.header` names `Authorization`, and
  a rule template whose header block writes an `Authorization:` line (the once, snapshot and
  stray step templates are checked the same way). A header name only the rendering produces is
  refused at the bind — transient, and the rendered value is never quoted.
* **The token is cached per target**: reused until a minute before its lifetime ends (half the
  lifetime when the endpoint reports two minutes or less, so a very short one is not cached at
  all), one hour when the answer names no `expires_in` (Google's and Entra's usual hour), a
  claimed lifetime trusted no further than 24 h and read as a number or a numeric string. One
  token request is in flight at a time — concurrent sends of one target cost one token and share
  it — and the cache is dropped at once by new bytes behind any secret reference (a rotation
  applies without a reload), by changed `iss`/`sub`/`aud` for `jwt_bearer`, and by a 401 from the
  endpoint.
* **Outcomes**: a token-endpoint failure of any kind — transport, any 4xx (including
  `invalid_client`), any 5xx, a body that is not JSON, an answer with no `access_token`, a
  non-bearer `token_type`, an unusable `expires_in` — says nothing about the message, so it is
  **transient for every key** and names its cause; it is never a refusal. With `vars.oauth` set
  an endpoint 401 is transient whatever `expect` says (it speaks about the credential, not about
  this message) and drops the cached token, so the next attempt presents a new one; every other
  status keeps the http rules ([above](#targets)).
* **Nothing secret gets out in target errors or status**: the access token, the client secret, the
  service-account key and the signed assertion never reach a log line through a target error at any
  `RUST_LOG` level, a per-item reason, the target-originated text in `last_error`, `/status`'s error
  text or a URL. The credential inputs are references resolved on use and dropped, `target.vars`
  and `/status` hold the references alone, an answer that echoes a credential or a token it handed
  out is scrubbed and clipped to one short line, and messages name the token endpoint by its origin
  — scheme, host, port — never its path. The common scrub above covers every target error,
  per-item reason, the target-originated text in `last_error` and dead-letter `reason`, including
  OAuth and Pub/Sub tokens; values shorter than four bytes are left unchanged. HTTP parse errors
  name only the line and part, and a mistaken credential literal's error names the field and scheme
  only. The dead-letter `key` remains the full rendered key described under [Undelivered
  keys](../README.md#undelivered-keys).
* **The token host's TLS** is verified on the built-in roots, never on the target's `vars.tls`:
  a `server_name` pinned for the API host must not be reused to verify the token host (a private
  CA for a token host is not supported yet; a broker on `http://127.0.0.1` — plain http is
  accepted on loopback — is today's workaround).

### SQL targets

`mysql` and `pgsql`: the template renders one SQL statement, run on the target database. One
action is one statement, enforced twice: lazywf refuses a top-level `;` followed by more (the
error names the statement count) and an executable comment (`/*! … */`, `/*!NNNNN … */`,
`/*M! … */` — the server would run its body as SQL); optimizer hints (`/*+ … */`) stay allowed.
The server enforces it too: MySQL and MariaDB run the statement as a prepared statement, which
the server refuses to run as more than one, and PostgreSQL runs it through the extended protocol,
which refuses batches as well. A server refusal is not transient: it is a refusal in `last_error`
(MySQL's error 1295 for a kind that cannot be prepared, 1064 for a second statement after the
`;`).

On MySQL, the kinds that cannot be prepared cannot run through a `mysql` target:
`CREATE` / `DROP TRIGGER`, `CREATE` / `DROP PROCEDURE`, `BEGIN` / `START TRANSACTION`,
`SAVEPOINT`, `USE`, `LOCK TABLES` / `UNLOCK TABLES`, `SHOW WARNINGS`, `HANDLER`, `XA START`,
`LOAD DATA` and `PREPARE` / `EXECUTE` (on MariaDB, only `PREPARE` / `EXECUTE` is refused).
`COMMIT` and `ROLLBACK` still run, so a statement must not open a transaction on MySQL
([SQL syntax permitted in prepared statements](https://dev.mysql.com/doc/refman/8.0/en/sql-prepared-statements.html#prepared-statements-permitted)).

Each connect pins the session so quoting is sound: MySQL `SET NAMES utf8mb4` with backslash
escapes on, PostgreSQL UTF-8 with
`standard_conforming_strings`. Put values in with `sql_quote` (a string literal of the target's
dialect, `NULL` for null; numbers are quoted too and converted by the server) and names with
`sql_ident`. Deadlocks, lock waits, timeouts and lost connections are transient; other SQL errors
count as refusals (see [security](#security)). Give the account only the rights the template
needs.

```
{{#each docs}}{{#if (eq op "delete")}}DELETE FROM copy WHERE id = {{sql_quote key}}
{{else}}INSERT INTO copy (id, name, doc) VALUES ({{sql_quote key}}, {{sql_quote doc.name}}, {{sql_quote (json doc)}})
ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, doc = EXCLUDED.doc{{/if}}{{/each}}
```

### SQS targets

`sqs` sends to an Amazon SQS queue: one `SendMessageBatch` per action, one entry per key (`Id` is
the key's index in the batch), and the answer reports each entry by that `Id` — the kind's answer
is per item, not per action.

* **Batch limits.** With `fire_per = batch`, `batch_max_keys` is required and holds 1 to 10 (the
  most entries a `SendMessageBatch` takes); a rule without it, or with more, does not load.
  `batch_max_bytes` defaults to 262144 (256 KiB, the most a request takes) and cannot be set
  higher with `fire_per = batch`. With `fire_per = key`, `batch_max_bytes` is accepted without a
  batch-size refusal and has no effect; each key is its own one-entry request, so no batch is sized.
* **Outcomes.** An entry in `Successful` whose `expect` is met is confirmed, and its key is never
  sent again. An entry in `Failed` with `SenderFault: true` is refused on its own (no bisection:
  the answer names the entry); five such refusals, while other keys went through, drop the key and
  name it in `last_error`. Any other `Failed` entry, and an entry the answer does not name, is
  retried — only the entries that did not go through wait, and the batches not yet sent wait with
  them. A whole-request refusal (an error code that is not transient) is bisected down to the key
  that fails alone, as with `http`.
* **FIFO queues.** A queue whose name ends in `.fifo` is FIFO: the rule's selects must return a
  `version` column (refused at load without it), which the template writes as the entry's
  `MessageDeduplicationId`; the key is the `MessageGroupId` (`{{json key}}`). Use a version that
  changes with each state you want delivered: the queue's deduplication drops an entry whose id it
  already saw, so a version shared by two keys drops one of them; a NULL version leaves the entry
  without an id, which the queue refuses on its own (and drops after five refusals).
* **Reset steps.** The kind only appends: a sent message cannot be recalled or deleted by key. A
  `for_each: stray` step does not load ("a stray cleanup needs a target that can delete keys; kind
  sqs only appends"). A `once` step whose template purges the queue (`PurgeQueue`) does load: one
  WARN per such step names the rule, the step, the kind, the action and that "PurgeQueue
  drops every record in the queue, not only this rule's" ([Reset steps](#reset-steps)); the action
  is recognized in the step's text, so a purge assembled from variables is not named. Still
  allowed: `once` (an announcement message), `for_each: snapshot` (every key is sent again;
  consumers must tolerate that) and `reset_requested`.
* **Contract.** The queue receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: an entry can arrive twice (a retry after a lost answer; a snapshot
  reset), and only a FIFO queue's deduplication filters repeats. Consumers apply an entry as the
  key's current state and drop what they applied already. On a FIFO queue one key's entries keep
  their order (they share its `MessageGroupId`); across keys, and on a standard queue, no order is
  guaranteed.

### Kinesis targets

`kinesis` sends to an Amazon Kinesis stream: one `PutRecords` per action, one record per key, and
the answer gives the records back in request order — record *i* of the answer is record *i* of
the request, so the kind's answer is per item, not per action.

* **Batch limits.** With `fire_per = batch`, `batch_max_keys` is required and holds 1 to 500 (the
  most records a `PutRecords` takes); a rule without it, or with more, does not load.
  `batch_max_bytes` defaults to 5242880 (5 MiB, the most a request takes, the base64 `Data`
  counted) and cannot be set higher. With `fire_per = key` each key is its own one-record request,
  so no batch is sized.
* **Outcomes.** A record without an `ErrorCode` was stored, and `expect` is evaluated for it: met,
  its key is confirmed and never sent again; not met, the record is refused on its own. A record
  whose `ErrorCode` is `ProvisionedThroughputExceededException`, `InternalFailure` or
  `ServiceUnavailable` is transient: its key waits and is sent again later with its newest
  document. Any other `ErrorCode` refuses
  that record on its own (no bisection: the answer names it by position); five such refusals,
  while other keys went through, drop the key and name it in `last_error`. A record the answer
  does not name is retried — only the records that did not go through wait, and the requests not
  yet sent wait with them. A whole-request refusal (an error code that is not transient) is
  bisected down to the key that fails alone, as with `http`.
* **Reset steps.** The kind only appends: a put record cannot be recalled, so a stray cleanup has
  no effect on the stream. A `for_each: stray` step does not load ("a stray cleanup needs a target
  that can delete keys; kind kinesis only appends"). A `once` step whose template deletes the stream
  (`DeleteStream`) does load: one WARN per such step names the rule, the step, the kind, the
  action and that "DeleteStream deletes the stream and drops every record in it, not only this
  rule's" ([Reset steps](#reset-steps)); the action is recognized in the step's text, so a delete
  assembled from variables is not named. Still allowed: `once` (an announcement record), `for_each:
  snapshot` (every key is put again as a new record; consumers must tolerate that) and
  `reset_requested`.
* **Contract.** The stream receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: a record can arrive twice (a retry after a lost answer; a snapshot
  reset). With `PartitionKey` set to the key, one key's records land on one shard, in order;
  across keys, no order is guaranteed. The key must be 1 to 256 bytes. Consumers apply a record
  as the key's state as of the time it was put, and tolerate repeats.

### Lambda targets

`lambda` invokes an AWS Lambda function: one `Invoke` per action, signed SigV4 for service
`lambda` to `/2015-03-31/functions/<function>/invocations` (with `?Qualifier=` when the endpoint
gives one). The template renders the payload only — the request body; the tool writes the
request line and headers (`X-Amz-Invocation-Type: RequestResponse` or `Event`), signs it and
sends it. The kind's answer is per item: a synchronous result may name the items that do not go
through in `batchItemFailures`.

* **The endpoint and invocation.** `aws-lambda://[<region>/]<function-name>[:<qualifier>]`
  (`?invocation=sync` the default — RequestResponse, the answer is the function's result;
  `?invocation=event` — Event, queued, answered 202 before the function runs), and
  `?endpoint=` for emulators and VPC endpoints, as for `sqs` and `kinesis`. A function given as
  an ARN is refused: name it in the endpoint.
* **Payload limits.** One synchronous Invoke takes 6 MB, one event Invoke 1 MB (Lambda's MB is
  1,024 KB). `batch_max_bytes` cannot be set above the invocation's limit (refused at rule
  load), and a batch is split to it when unset; a payload over the limit is refused on its own.
* **Outcomes.** Synchronous: a 200 without `X-Amz-Function-Error` is judged by `expect` over the
  result (`body` the result); a function error (`Handled` or `Unhandled`) refuses the invocation
  on its own (strikes; a batch is bisected down to the failing key). `batchItemFailures` in the
  result lists the items that do not go through: only those keys wait (they are retried with
  their newest state), the others are met. An identifier the function lists that is not a key of
  the batch is a wrong answer: nothing from it is trusted. Event: a 202 is met (no `expect`;
  fire-and-forget — Lambda may deliver the event more than once, so the function must be
  idempotent). A non-2xx answer follows the usual rules: 5xx, 408, 429 and the AWS throttling
  codes are transient, every other error is a refusal.
* **Reset steps.** A `for_each: stray` step does not load ("a stray cleanup needs a target that
  can list keys; kind lambda cannot"): a function cannot list what it was invoked with. Still
  allowed: `once` (one invocation, an announcement for example), `for_each: snapshot` (every
  key is invoked again; the function must tolerate that) and `reset_requested`.
* **Contract.** The function receives what the template renders, at least once: a synchronous
  invocation whose answer was lost is sent again with the newest state, and an event invocation
  may be delivered more than once. A long function raises the target's `timeout_ms`
  (synchronous invocations wait for their result).

### EventBridge targets

`eventbridge` sends to an Amazon EventBridge event bus: one `PutEvents` per action (AWS JSON
1.1, `X-Amz-Target: AWSEvents.PutEvents`, signed SigV4 for service `events`), one entry per key,
and the answer gives the entries back in request order — entry *i* of the answer is entry *i* of
the request, so the kind's answer is per item, not per action.

* **The endpoint.** `aws-eventbridge://[<region>/]<event-bus>`: the bus a name (1 to 256
  letters, digits, `-`, `_` or `.`) or its ARN, which names its own region; exactly one endpoint,
  and `?endpoint=` for emulators and VPC endpoints, as for `sqs` and `kinesis`. The region comes
  from the URL or the AWS default settings (above). `vars.region`, `vars.event_bus_name` and
  `vars.event_bus_arn` are refused: the region and the bus go in the endpoint. Credentials: as
  `sqs`, `kinesis` and `lambda` — [AWS credentials](#aws-credentials).
* **Batch limits.** With `fire_per = batch`, `batch_max_keys` is required and holds 1 to 10 (the
  most entries a `PutEvents` takes); a rule without it, or with more, does not load.
  `batch_max_bytes` defaults to 1048576 (1 MB, the most the entries of one request sum to, the
  JSON around them counted) and cannot be set higher with `fire_per = batch`. With `fire_per = key`,
  `batch_max_bytes` is accepted without a batch-size refusal and has no effect; each key is its own
  one-entry request, so no batch is sized.
* **The rendered request.** The template renders the whole request (as for `sqs` and `kinesis`):
  the `POST /` line with `X-Amz-Target: AWSEvents.PutEvents`, `Content-Type:
  application/x-amz-json-1.1`, and a `{"Entries": […]}` body — exactly one entry per key
  (`Entries[i]` is answered by position), each entry holding `Source`, `DetailType` and `Detail`
  as non-empty strings (PutEvents requires all three on every entry; `Detail` is the document's
  JSON in `{{json (json doc)}}`), the bus from the endpoint (`"EventBusName": {{json
  endpoint.bus}}`), and the optional `Resources`, `Time` and `TraceHeader`. The entries are
  checked before the request is signed and sent: a batch whose entries are wrong is a
  whole-request refusal, bisected down to the key that fails alone (as with `http`).
  `endpoint.bus` and `endpoint.region` name the bus and the region.
* **Outcomes.** An entry with an `EventId` was stored, and `expect` is evaluated for it: met,
  its key is confirmed and never sent again; not met, the entry is refused on its own. An entry
  whose `ErrorCode` is `ThrottlingException`, `ProvisionedThroughputExceededException`,
  `RequestThrottled`, `ServiceUnavailable` or `InternalFailure` is transient: its key waits and
  is sent again later with its newest document. Any other `ErrorCode` refuses that entry on its
  own (no bisection: the answer names it by position); five such refusals, while other keys went
  through, drop the key and name it in `last_error`. An entry the answer says nothing about
  (neither `EventId` nor `ErrorCode`) waits — only the entries that did not go through wait.
  A non-2xx answer follows the usual rules: 5xx, 408, 429 and the AWS throttling codes are
  transient, every other error is a refusal; an answer that is not JSON fails the whole action
  as transient.
* **Reset steps.** The kind only appends: an event that went out cannot be recalled. A
  `for_each: stray` step does not load ("a stray cleanup needs a target that can delete keys;
  kind eventbridge only appends"). A `once` step whose template deletes the bus (`DeleteEventBus`)
  does load: one WARN per such step names the rule, the step, the kind, the action and that
  "DeleteEventBus deletes the event bus and every rule on it" ([Reset steps](#reset-steps)); the
  action is recognized in the step's text, so a delete assembled from variables is not named. Still
  allowed: `once` (an announcement entry), `for_each: snapshot` (every key is sent again; consumers
  must tolerate that) and `reset_requested`.
* **Contract.** The bus receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: an entry can arrive twice (a retry after a lost answer; a snapshot
  reset). Consumers apply an entry as the key's current state and drop what they applied already.
  No order is guaranteed, within one key or across keys.

### SNS targets

`sns` publishes to an Amazon SNS topic: one `PublishBatch` per action (the query protocol: a
form-encoded `POST /` with `Action=PublishBatch&Version=2010-03-31`, signed SigV4 for service
`sns`), one entry per key, and the answer reports each entry by its `Id` — the kind's answer is
per item, not per action. AWS answers the JSON form of the operation too; the query protocol is
the one used and tested (the emulator the tests run against answers the JSON form with a 500).

* **The endpoint.** `aws-sns://[<region>/]<account-id>/<topic-name>`: the account id twelve
  digits, the topic name 1 to 256 letters, digits, `-` or `_`, optionally ending in `.fifo`
  (a FIFO topic); exactly one endpoint, and `?endpoint=` for emulators and VPC endpoints, as
  for `sqs`. The region comes from the URL or the AWS default settings (above). `vars.region`,
  `vars.account_id`, `vars.topic_name` and `vars.topic_arn` are refused: they go in the
  endpoint. Credentials: as `sqs`, `kinesis`, `lambda` and `eventbridge` —
  [AWS credentials](#aws-credentials).
* **Batch limits.** With `fire_per = batch`, `batch_max_keys` is required and holds 1 to 10
  (the most entries a `PublishBatch` takes); a rule without it, or with more, does not load.
  `batch_max_bytes` defaults to 262144 and cannot be set higher with `fire_per = batch`: that is
  the topic's `MaximumMessageSize` by default, and the same number bounds one message and all the
  messages of one request together. `vars.maximum_message_size` states the topic's value for
  the target, as kafka's `vars.message_max_bytes` states the broker's: 1 to 1048576 (1 MiB,
  the most AWS gives a topic), refused otherwise; a smaller value only tightens the check.
  With `fire_per = key`, `batch_max_bytes` is accepted without a batch-size refusal and has no
  effect; each key is its own one-entry request, so no batch is sized.
* **The rendered request.** The template renders the whole request (as for `sqs`, `kinesis`
  and `eventbridge`): the `POST /` line with `Content-Type: application/x-www-form-urlencoded`,
  and the form body — `Action=PublishBatch`, `Version=2010-03-31`, the topic
  (`TopicArn={{url_encode endpoint.topic_arn}}`), and one
  `PublishBatchRequestEntries.member.<n>.<Field>` group per key. Members are numbered from 1
  (`{{add @index 1}}`); each group holds `Id` (the key's index in the batch, from 0:
  `{{@index}}` — what the answer names the entry by) and `Message` (the document's JSON,
  `{{url_encode (json doc)}}`) as non-empty values, and on a FIFO topic the required
  `MessageGroupId`. The entries are checked before the request is signed and sent: a batch
  whose entries are wrong is a whole-request refusal, bisected down to the key that fails
  alone (as with `http`). `endpoint.topic_arn`, `endpoint.topic`, `endpoint.region` and
  `endpoint.fifo` name the topic.
* **Outcomes.** An entry in `Successful` was stored and `expect` is evaluated for it (`body`
  holds its `MessageId`, `status` is the request's HTTP status): met, its key is confirmed and
  never sent again; not met, the entry is refused on its own. An entry in `Failed` whose
  `SenderFault` is true is refused on its own (no bisection: the answer names it by its `Id`);
  five such refusals, while other keys went through, drop the key and name it in `last_error`.
  Any other `Failed` entry — one without `SenderFault` true — and an entry the answer does not
  name is transient: its key waits and is sent again later with its newest document. A
  non-2xx answer follows the usual rules, its error code read from the query protocol's error
  document too (the kind's transient codes are the common ones plus `InternalError` and
  `KMSThrottling`, the latter as HTTP 400).
* **FIFO topics.** A topic whose name ends in `.fifo` is FIFO: the rule's selects must return a
  `version` column (refused at load without it), which the template writes as the entry's
  `MessageDeduplicationId`; the key is the `MessageGroupId` (`{{json key}}`). As for a FIFO
  queue: the topic's deduplication drops an entry whose id it has already seen, so a version
  shared by two keys drops one of them, and a NULL version leaves the entry without an id,
  which the topic refuses on its own (and drops after five refusals).
* **Reset steps.** The kind only appends: a published message cannot be recalled. A `for_each:
  stray` step does not load ("a stray cleanup needs a target that can delete keys; kind sns only
  appends"). A `once` step whose template deletes the topic (`DeleteTopic`) does load: one WARN per
  such step names the rule, the step, the kind, the action and that "DeleteTopic deletes
  the topic and every subscription on it" ([Reset steps](#reset-steps)); the action is recognized
  in the step's text, so a delete assembled from variables is not named. Still allowed: `once` (an
  announcement message), `for_each: snapshot` (every key is sent again; subscribers must tolerate
  that) and `reset_requested`.
* **Contract.** The topic receives the latest state of each key, not a log of every change,
  and delivery is at-least-once: an entry can arrive twice (a retry after a lost answer; a
  snapshot reset). Subscribers apply an entry as the key's current state and drop what they
  applied already. On a FIFO topic one key's messages keep their order (they share its
  `MessageGroupId`); across keys, and on a standard topic, no order is guaranteed.

### AMQP targets

`amqp` sends to an AMQP 0-9-1 broker (RabbitMQ): one message per action — one `mandatory`
publish, the message persistent — and the broker's publisher confirm is the answer: an ack is
judged by `expect`, a `basic.return` (the message was not routed anywhere) is refused on its own,
and a nack or a lost confirm is transient.

* **One message per action.** `fire_per` must be `key`: one action is one message, so there is no
  batch to size. `fire_per = batch` is refused at rule load ("kind amqp sends one message per
  action: set `fire_per = key`").
* **The rendered message.** The first line is `PUBLISH /<exchange>/<routing-key>`, then a
  `Message-Id: <key>` header (the only header; the key, required), a blank line, and a JSON body
  (one JSON value, sent as written):

  ```text
  PUBLISH /orders/order.changed
  Message-Id: 42

  {"key":42,"op":null,"doc":{"sku":"a","qty":3}}
  ```

  The exchange is the path segment before the first `/` (`//queue` is the default exchange); the
  routing key is everything after it (it may hold `/`); both are taken as written. Exchange,
  routing key and `Message-Id` are at most 255 bytes each (AMQP short strings). A blank render
  sends nothing.
* **The confirm.** With `expect` empty, an ack is met; else `expect` runs over the confirm's row
  (`status` 200 / `text` `ack` on an ack; `status` 312 / `text` `return` / `body`
  `{"reply_code", "reply_text"}` on a return; `status` NULL / `text` `nack` on a nack), and an
  ack whose condition is not met is refused on its own. A returned message is refused whatever
  the condition says (no queue is bound to the routing key); a nack is never judged by `expect`
  (it is transient).
* **Outcomes.** An unmet `expect` on an ack, and a `basic.return` (reply 312, `NO_ROUTE`), refuse
  the key on its own; five such refusals, while
  other keys went through, drop the key and name it in `last_error`. A nack, a failed publish, a
  lost connection, and no confirm within `timeout_ms` are transient: the message may or may not
  have reached the broker, so the key is sent again (at-least-once). A failed publish drops the
  broker session; the next send opens a new one.
* **One publish in flight.** Publishes to one endpoint run one at a time (a publish holds the
  endpoint's session until its confirm arrives; lapin can hand a confirm to the wrong publish
  when several are in flight on one channel); different endpoints of the target run in parallel.
* **TLS.** `amqps://` is TLS, `verify-full` by default: the chain against the Mozilla roots and
  the `tls.ca` files, and the host name. The modes the client cannot express are refused at load,
  naming the mode: `required` and `verify-ca`, `tls.server_name`, and `disabled` on `amqps://`.
* **Reset steps.** The kind only appends: a sent message cannot be recalled. A `for_each: stray`
  step does not load ("a stray cleanup needs a target that can delete keys; kind amqp only
  appends"). Still allowed: `once` (it publishes one message, an announcement for example) and
  `for_each: snapshot` (every key is published again, as new messages).
* **Contract.** The exchange receives the latest state of each key, not a log of every change,
  and delivery is at-least-once: a message whose confirm was lost (a connection drop, a broker
  restart, a timeout) is published again, so a consumer accepts duplicates — the message id is
  the key, and the body carries the key's current state (here `op` and `doc`), so a consumer
  keeps the newest message per key. Several changes of one key within the debounce window arrive
  as one message, and a delete is the key's last state. Across keys no order is guaranteed.
* **Into a stream queue.** A queue declared with `x-queue-type: stream` and bound to the
  exchange and routing key the target publishes to takes this kind's messages as they are —
  the same envelope, the same publisher confirms, the same outcomes — onto RabbitMQ's
  append-only log. The integration suite does exactly this: the target is such a queue, every
  key arrives with its document (insert, update, delete), and after the broker is cut off and
  lazywf restarts over it the log holds every key again — at-least-once, since a re-send can
  store a message twice. A stream is read by consuming it, not with `basic.get`: a consumer
  with the `x-stream-offset` argument (`first` starts at the beginning of the log), a prefetch
  and acknowledgements (the acks are the credit that advances the consumer's offset) reads the
  log without removing anything from it. For the native stream protocol — throughput, super
  streams — the kind is another one: [RabbitMQ stream targets](#rabbitmq-stream-targets).

### SMTP targets

`smtp` sends to an SMTP server: one mail per action, written and addressed by the template, over
one connection per endpoint that stays open while the server accepts. The server's reply is the
answer: an accepted message is judged by `expect`, a 4xx is transient, a 5xx is refused on its
own.

* **One message per action.** `fire_per` must be `key`: one action is one mail, so there is no
  batch to size. `fire_per = batch` is refused at rule load ("kind smtp sends one message per
  action: set `fire_per = key`").
* **The rendered message.** The header lines, a blank line, the body:

  ```text
  From: sender@example.com
  To: a@example.com, b@example.com
  Cc: c@example.com
  Subject: order 42 changed
  Content-Type: text/plain; charset=utf-8

  {"key":42,"op":null,"doc":{"sku":"a","qty":3}}
  ```

  The headers are `From`, `To`, `Cc`, `Subject`, `Reply-To` and `Content-Type`, each exactly
  once: an unknown or repeated header, a folded (continuation) line, or a control character in a
  header line is refused, as http refuses it in a request line — data cannot start an SMTP
  conversation. Addresses are one line each, `user@domain`, comma-separated; `Content-Type` is
  `text/plain` or `text/html`, its optional `charset` parameter must be `utf-8`. The message
  goes on the wire as it was rendered (its line endings turned into CRLF): nothing of it is
  rebuilt, so the server sees what the template wrote. A blank render sends nothing.
* **The envelope.** The sender is `From` and the recipients are `To` plus `Cc`, at most
  `vars.recipients` of them (an unsigned JSON integer or a string of digits, 1 or more; an omitted
  or `null` value defaults to 50). A `Bcc` has no envelope to go into, so the header is refused.
* **The reply.** `expect` sees one row: the reply code as `status`, the reply as `text`
  ([above](#targets)). With `expect` empty, a 2xx after the message is met. A 4xx (421 and 451
  among them: throttling, greylisting) is transient: the key waits and is sent again with
  backoff. A 5xx refuses the key on its own (strikes; five of them while other keys go through
  drop the key and name it in `last_error`). A connection, TLS or STARTTLS failure is transient
  too: the mail may or may not have reached the server, so it is sent again (at-least-once).
* **One connection per endpoint.** A send holds the endpoint's connection until its reply is
  read; the connection is kept while the server accepts and dropped on every other answer (a
  4xx, a 5xx, a broken or a timed-out session), so a refused mail costs one reconnect and
  accepted mails reuse the session. The whole send is bounded by the target's `timeout_ms`;
  different endpoints of the target run in parallel.
* **Credentials.** The session authenticates with `vars.username` and `vars.password`, which go
  together or not at all and are resolved on every connect. `vars.username` is a literal or a
  reference to where the value really lives — `env://NAME` for an environment variable,
  `file:///absolute/path` for a file under `LAZYWF_SECRET_DIRS`; `vars.password` is the target's
  credential and so a reference only (a literal is refused at load): the same two forms, no literal
  ([above](#targets)). The auth itself is PLAIN, then LOGIN, whichever the server offers first;
  without credentials the mail goes anonymously, when the server takes it. They never go in the
  endpoint: a `user:password@` in the URL is a load error, as are a path, a query, a fragment and
  an IPv6 literal.
* **TLS.** `smtp://` connects plain and upgrades with STARTTLS, which is mandatory unless `tls`
  says `disabled` (port 587 by default); `smtps://` is implicit TLS from the connection (465).
  Both default to `verify-full`: the chain against the Mozilla roots and the `tls.ca` files, and
  the host name. `verify-ca` checks the chain only, `required` encrypts without checking the
  certificate, and `disabled` skips TLS — on `smtp://` only: `smtps://` with `disabled` is a
  load error. `tls.server_name` is refused: the endpoint's host name is the one checked.
* **Reset steps.** The kind only appends: a sent mail cannot be recalled. A `for_each: stray`
  step does not load ("a stray cleanup needs a target that can delete keys; kind smtp only
  appends"). Still allowed: `once` (it sends one mail, an announcement for example) and
  `for_each: snapshot` (every key is mailed again, as new messages).
* **Contract.** The mailbox receives the latest state of each key, not a log of every change,
  and delivery is at-least-once: a mail whose reply was lost (a connection drop, a timeout) is
  sent again, so a reader keeps the newest mail per key. Several changes of one key within the
  debounce window arrive as one mail, and a delete is the key's last state. Across keys no order
  is guaranteed.

### Pub/Sub targets

`pubsub` sends to a Google Cloud Pub/Sub topic: one `topics.publish` request per action, rendered
by the template. The outcome is whole-action: the publish answer names its messages by order,
not by key, so one publish is either met, refused or transient for all of its messages.

* **The endpoint.** `gc-pubsub://<project>/<topic>` (each name 1 to 255 letters, digits or
  `._~+-`), exactly one. `?endpoint=http(s)://host:port` (the only query parameter) is the
  service address — the emulator or a private endpoint. Credentials never go in the URL (a
  `@` is a load error); a `gc-pubsub://` endpoint is for `kind pubsub` only, and `pubsub` takes
  only `gc-pubsub://` endpoints.
* **Credentials.** `vars.credentials_ref` (optional): a reference (`env://NAME` or
  `file:///absolute/path`) to a service-account key (JSON), read on every use — never a literal
  key. Without it, Application Default Credentials: `GOOGLE_APPLICATION_CREDENTIALS` (a
  service-account key or an `external_account` file), then the gcloud ADC file, then the metadata
  server (GCE, GKE, Workload Identity). With `?endpoint=` and no reference, no credentials are sent
  (the emulator takes anonymous requests). The access token is reused until 300 s before its
  one-hour lifetime ends; a 401 from the service drops it.
* **The rendered request.** The tool sends only `POST
  /v1/projects/<project>/topics/<topic>:publish` for the endpoint's own project and topic (any
  other rendered request is refused); the template gives the rest: `Content-Type:
  application/json` and a `{"messages": […]}` body. Each message's `data` is the document's JSON
  in base64 (the `base64` helper), and its `attributes` carry `key` and `op` (strings, checked).
  `orderingKey` is optional and comes from the template, not from the target: `vars.ordering`
  is an optional boolean flag (checked at load) exposed to templates as
  `@root.target.vars.ordering`. When it is true, render the field conditionally, for example
  `{{#if @root.target.vars.ordering}}, "orderingKey": {{json key}}{{/if}}` inside each message;
  the example below shows the complete body. The tool sends the rendered body unchanged. The
  endpoint's project and topic are `endpoint.project` / `endpoint.topic`.
* **Batch limits.** `topics.publish` takes at most 1000 messages and 10 MB per request: with
  `fire_per = batch`, `batch_max_keys` is required and holds 1 to 1000; `batch_max_bytes` cannot
  exceed 10000000. A rendered body over the limits is refused on its own.
* **Ordering.** With `vars.ordering` true and the conditional above rendering an `orderingKey`
  for each message, a subscriber with message ordering on receives one key's messages in publish
  order. lazywf keeps that order across retries: one lane per rule, and a failed publish is
  retried with the same key and the same rendered `orderingKey` (there is no resume step:
  `resumePublish` is a client-library method, and lazywf publishes over REST). Without that flag
  and conditional, no per-key order is promised.
* **Outcomes.** A 2xx whose `messageIds` list reaches every message sent is judged by `expect`
  over the answer (a shorter list waits — it is not known to be stored). A 400
  `INVALID_ARGUMENT` is the only refusal: it is bisected down to the failing key (strikes; five
  drop the key). 401 / 403 / 404, 429, 5xx, a 400 `FAILED_PRECONDITION` and every other non-2xx
  answer, and a transport error, are transient (retried with backoff, indefinitely).
* **Reset steps.** The topic only appends: a `for_each: stray` step does not load ("a stray
  cleanup needs a target that can delete keys; kind pubsub only appends"), and neither does a
  `once` or `snapshot` step whose template names a seek, a detach, a delete, a purge, a
  subscription, or a topic other than the publish path ("pubsub targets only publish"). Still
  allowed: `once` (it publishes one message, an announcement for example) and `for_each:
  snapshot` (every key is published again; consumers dedupe by the `key` attribute).
* **Contract.** The topic receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: a publish whose answer was lost is sent again, so a consumer
  dedupes by the `key` attribute and keeps the newest message per key. Several changes of one
  key within the debounce window arrive as one message, and a delete is the key's last state.

### Kafka targets

`kafka` produces to a broker of the Kafka protocol (Apache Kafka, Redpanda, Amazon MSK and
Azure Event Hubs all speak it): one action is one produce of a batch of records, one record per
key, and the answer maps the produce answer of each partition onto that partition's records, so
the kind's answer is per item, not per action. The client is `rskafka`, pure Rust: no librdkafka,
so the image grows no native Kafka dependency.

* **The endpoint.** `kafka://<broker>[:port][,<broker>[:port]…]/<topic>`, or `kafkas://` for
  TLS (default ports 9092 / 9093); exactly one endpoint: one broker set and the one topic it
  writes to (a batch is answered per item, which the engine sends to a single endpoint — as
  `sqs`, `kinesis` and `lambda` take one endpoint too). The topic is 1 to 249 letters, digits,
  `-` or `.`, except the exact names `-` and `..`, which are refused; the target never creates
  one: a topic the broker does not list is refused (below).
  No credentials in the URL (a `@` is a load error), no query string and no fragment; a
  `kafka://` or `kafkas://` URL belongs to `kind kafka` only. The endpoint context names the
  topic (`endpoint.topic`) and the broker set (`endpoint.brokers`: `{host, port}` per broker),
  and [LAZYWF_ALLOWED_HOSTS](#security) matches every broker of the set.
* **Credentials and TLS.** `vars.sasl` selects the SASL mechanism — `plain`, `scram-sha-256`
  (also `scram_sha_256`) or `scram-sha-512` (also `scram_sha_512`) — and needs `vars.username`
  (a reference or a literal, as `amqp` takes it) and
  `vars.password` (a reference, never a literal; it is a secret of the kind); both are resolved
  on every connect, so a rotated secret file applies at the next connection. Without
  `vars.sasl` the connection is anonymous. `kafkas://` is TLS, `verify-full` by default: the
  chain against the Mozilla roots and the `tls.ca` files, and the host name of every broker;
  `tls.server_name` is refused (each broker's own name is checked) and so is `disabled` on
  `kafkas://`.
* **The rendered action.** One action, one produce: the template renders `POST /` with a body
  of

  ```text
  POST / HTTP/1.1
  Content-Type: application/json

  {"records": [{"value": …, "headers": {"op": "upsert"}}, {"value": …}]}
  ```

  Record *i* takes the document key `keys[i]` as its record key, its rendered `value` (one JSON
  value, serialized compactly; null is refused — render an empty object for a delete) and
  optional `headers` (string to string); a record carries `value` and `headers` only, and the
  records' count must match the keys'. A `once` reset step has no keys: its records are keyless
  and land on partition 0. A blank render sends nothing; a body that is not that JSON is
  refused.
* **Partition choice.** The record key is the document key, and the partition is what the
  brokers' own default partitioner makes of it — the murmur2 hash of the key, made positive and
  taken modulo the topic's partition count — so one key always lands on the same partition, and
  its records arrive in order. Across keys no order is guaranteed.
* **Compression and the batch limit.** The produce's batch is compressed per target:
  `vars.compression` is `none`, `gzip`, `lz4` or `zstd` (zstd by default). The largest batch a
  target takes is the broker's `message.max.bytes`, 1 MiB by default, raised per target by
  `vars.message_max_bytes` (1 to 4294967295); with `fire_per = batch`, `batch_max_bytes` above
  the target's limit does not load, and a batch is split to it when unset.
* **Outcomes.** The produce answer of a partition maps onto that partition's records. A base
  offset: sent — `expect` then sees, per record, `body` `{"topic": …, "partition": …, "offset":
  …}` (no `expect`: met), and a record whose condition is not met is refused on its own.
  Retriable broker errors (leader not available, not leader for the partition, a timeout,
  throttling, the network), a whole-call connection failure, a produce's
  `UnknownTopicOrPartition` (stale routing: the failed step clears the cached partitions, so the
  next attempt re-reads them) and any code the client cannot judge (the broker's
  `UnknownServerError`, an unrecognised code) are transient: a retry cannot drop a key. Record
  too large, message too large, an unknown topic at the metadata check (the topic must exist:
  the target does not create one), an invalid record, an authorization or a SASL failure and an
  unsupported compression are refused. The broker refuses a whole record set over one record of
  it and names none — so a batch refused over a size or a format code is split in two and both
  halves produced again: the record the broker will not have is refused alone and its neighbours
  go through (bounded by 64 extra produces per action; a batch refused whole costs one produce).
  A failed step drops the connection and its cached partitions; the next action reconnects and
  re-reads the metadata.
* **One produce at a time.** Produces to one endpoint run one at a time (the endpoint's lock is
  held over all of an action's partition produces: one batch of records per partition, in one
  produce each, which is what keeps one key's records in their order — across keys there is none),
  as `amqp` holds its session; different targets and rules run in parallel. Every partition step
  is bounded by the target's `timeout_ms`.
* **Reset steps.** The kind only appends: a produced record cannot be recalled. A
  `for_each: stray` step does not load ("a stray cleanup needs a target that can delete keys;
  kind kafka only appends"), and the target cannot list keys either. Still allowed: `once` (one
  produce of keyless records, an announcement for example) and `for_each: snapshot` (every key
  is produced again, as new records) and `reset_requested`.
* **Contract.** The topic receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: a record can arrive twice (a retry after a lost answer; a snapshot
  reset), so a consumer reads the partition log and keeps the newest record per key. Several
  changes of one key within the debounce window arrive as one record, and a delete is the key's
  last state. One key's records keep their order (one key, one partition); across keys no order
  is guaranteed.

### RabbitMQ stream targets

`rabbitmq-stream` writes to a RabbitMQ stream — or to the partitions of a super stream — over
RabbitMQ's native stream protocol, port 5552 (5551 over TLS): one action is one publish batch
of records, one record per key, and the broker's publish confirm answers each record, so the
kind's answer is per item and not per action. The client is `rabbitmq-stream-client`, the
official pure-Rust one, used through its raw `Client`: the kind owns its connection and waits
for the confirms of a publish itself, exactly the kafka "kind owns its connection" shape. For a
stream queue on the AMQP 0-9-1 port the kind is `amqp` ([AMQP targets](#amqp-targets)); this
one is for throughput and super streams.

* **The endpoint.** `rabbitmq-stream://<host>[:port]/[<vhost>/]<stream>`, or
  `rabbitmq-stream+tls://` for TLS (default ports 5552 / 5551 — RabbitMQ's own stream ports);
  exactly one endpoint per target: one node and the stream its batches go to (a batch is
  answered per item, which the engine sends to a single endpoint, as `kafka` and `servicebus`
  take one too). The path is `<stream>` (the default vhost) or `<vhost>/<stream>`; `%2F`
  names the default vhost. The stream name is 1 to 255 letters, digits, `-`, `.`, `_` or `:`
  (as the broker names queues); the target never creates one, and neither creates the
  partitions of a super stream. No credentials in the URL (a `@` is a load error: they belong
  in `vars`), no query string and no fragment (TLS is the target's `tls`), and a
  `rabbitmq-stream://` or `rabbitmq-stream+tls://` URL belongs to `kind rabbitmq-stream` only.
  The endpoint context names the vhost and the stream (`endpoint.vhost`, `endpoint.stream`)
  next to `host`, `port` and `url`, and [LAZYWF_ALLOWED_HOSTS](#security) matches the host.
* **Credentials.** The stream protocol always asks for a SASL PLAIN account: `vars.username`
  (a reference or a literal, as `amqp` takes it) and `vars.password` (a reference, `env://` or
  `file://`, never a literal; a secret of the kind), and both are required — without them the
  target does not load. They are resolved on every connect, so a rotated secret file applies
  at the next connection, and neither reaches a log at any level.
* **The rendered action.** One action, one publish batch: the template renders `POST /` with a
  body of

  ```text
  POST / HTTP/1.1
  Content-Type: application/json

  {"records": [{"value": …, "routing_key": "order-1"}, {"value": …, "routing_key": null}]}
  ```

  Record *i* takes the document key `keys[i]` — it travels on the broker's message as the
  application property `lazywf_key` (the counterpart of `amqp`'s `Message-Id`; a `once` step
  has no keys and its records carry none) — its rendered `value` (one JSON value, serialized
  compactly; null is refused — render an empty object for a delete) and its optional
  `routing_key` (a string or null). A record carries `value` and `routing_key` only, and the
  records' count must match the keys'. A blank render sends nothing; a body that is not that
  JSON is refused.
* **Super streams and the partition choice.** A plain stream takes every record of the batch.
  The first batch asks the broker whether the named stream is a super stream (its partition
  list, cached per connection); if it is, each record's `routing_key` chooses the partition
  stream it goes to: **murmur3 of the routing key (seed 104729) modulo the length of the
  broker's partition list** — the rule `rabbitmq-stream-client`'s own super-stream producer
  uses, so the same key lands on the same partition either way — and one publisher is declared
  per partition stream, all of it on the connection to the endpoint's host. A super stream
  record without a routing key is refused on its own (nothing to route by); on a plain stream
  the routing key is carried and unused. A partition whose leader is another node answers
  `StreamNotAvailable`, which is transient here: front the cluster with a stream load
  balancer, or name the node that hosts the partitions.
* **Size.** The largest batch a target takes is one stream frame: 1 MiB (the client sends a
  publish batch as one frame and does not split it; there is no var to raise the limit). With
  `fire_per = batch`, a `batch_max_bytes` above it does not load, and a batch is split to it
  when unset; a batch that still goes over the frame limit is refused whole before anything
  goes on the wire, and the error names the template or the setting.
* **Outcomes.** A publish confirm for the record is **sent**: `expect` then sees, per record,
  `body` `{"stream": …, "publishing_id": …}` and status 200 (no `expect`: met), and a record
  whose condition is not met is refused on its own. Of the broker's publish-error codes only
  `FrameTooLarge` speaks positively about this one record and nothing else: it refuses that
  record **alone**, so its neighbours of the batch still arrive and only that key is struck.
  `AccessRefused` — the account may not publish to this stream — refuses the **whole call**
  and strikes no key: a super stream's partitions are separate streams with separate rights,
  and a per-record verdict would let a permissions mistake quietly drop the keys of the
  forbidden partition after five strikes while the others went through. A stream the broker
  does not know (refused at the publisher's declare — the target never creates one) and a
  refused SASL or vhost account (at the connect) are likewise a **refusal of the whole call**,
  found at link level once — never a per-message strike: with nothing confirmed in the batch
  the answer says nothing about one key on its own, so the keys stay pending and the rule
  retries until someone creates the stream or fixes the target — exactly `kafka`'s unknown
  topic at the metadata check. Everything that does not positively refuse this record is
  transient — a lost connection, no confirm within the target's `timeout_ms`, and every code
  that says "not now" or nothing (`StreamNotAvailable`, `InternalError`, a publisher gone
  stale, an unknown code): the connection drops and the next action reconnects; a retry cannot
  drop a key.
* **One batch at a time.** One publish batch at a time per endpoint: the endpoint's lock is
  held over all of an action's publishes; different targets and rules run in parallel (as
  `kafka` and `amqp` hold theirs).
* **TLS.** `rabbitmq-stream+tls://` is TLS, and this client verifies one way only:
  `verify-full` with `tls.ca` naming exactly one PEM file — the client trusts that file and
  nothing else (no Mozilla roots, no OS store) and checks the endpoint host's name itself, so
  a `+tls://` target without `tls.ca` is a load error: name the CA. The modes the client
  cannot express are refused at load, naming the mode: `required`, `verify-ca` (no host name
  check), `tls.server_name` (the endpoint's own host is always the one checked) and `disabled`
  on `rabbitmq-stream+tls://`; the crate's no-verification mode is never reachable.
  Handshakes run on the ring rustls provider, which the tool installs as the process default
  at startup.
* **Reset steps.** The kind only appends: a published record cannot be recalled and the target
  cannot list keys, so a `for_each: stray` step does not load. Still allowed: `once` (one
  publish of keyless records, an announcement for example), `for_each: snapshot` (every key
  published again, as new records) and `reset_requested`.
* **Contract.** The stream receives the latest state of each key, not a log of every change.
  Delivery is **at-least-once, with no broker-side deduplication yet**: the producer is
  unnamed and the publishing ids are the client's own per connection, so after a lost confirm
  or a restart re-send a consumer may see the same record twice (a record is never lost by
  that). A consumer reads the log and keeps the newest record per key — the document key
  travels as the `lazywf_key` application property. Several changes of one key within the
  debounce window arrive as one record, and a delete is the key's last state. Across keys no
  order is guaranteed.

### Service Bus targets

`servicebus` writes to an Azure Service Bus queue or topic over AMQP 1.0: one action is one batch
of messages sent over one sender link, with a disposition awaited for every transfer, so the
kind's answer is per item and not per action. The client is `fe2o3-amqp`, pure Rust, so the image
grows no native AMQP dependency.

* **The endpoint.** `sb://<namespace>.servicebus.windows.net/<queue-or-topic>`: exactly one per
  target (a batch is answered per item, which the engine sends to a single endpoint, as `kafka`,
  `sqs` and `sns` do), AMQP 1.0 over TLS on port 5671, always. No credentials in the URL (a `@`
  is a load error: they belong in `vars`), no query string, no fragment, and no
  `tls.server_name` (the endpoint's own host is the one checked). The entity is 1 to 260 letters,
  digits, `-`, `.` or `_`, does not start with `$` (the system nodes) and carries no
  `/subscriptions/` segment: a sender writes to the topic and the namespace fans the copy out. The
  `$` and the subscription are asked before that character set, so each is refused as the thing it
  is (`an entity path does not start with $`, `send to the topic, not to a subscription`) and not
  as a complaint about the characters they carry.
  The target creates nothing: a queue or topic that is not there refuses the target (below).
  The endpoint context names the entity (`endpoint.entity`) next to `host`, `port` and `url`, and
  [LAZYWF_ALLOWED_HOSTS](#security) matches the host.
* **The local broker.** Any host that is not `<namespace>.servicebus.windows.net` is the override
  for tests and self-hosted brokers — `sb://<host>:<port>/<address>`, the integration suite
  pointing it at its own RabbitMQ — where the path is the AMQP 1.0 address the broker is
  given verbatim (its leading `/` kept, `%` allowed for a percent-encoded segment: RabbitMQ's own
  form is `/queues/<name>`) and `tls: disabled` is allowed. Its own set is letters, digits, `-`,
  `.`, `_`, `/` and `%`, and the `$` and subscription refusals are asked ahead of it there too, in
  their own words (`an address does not start with $`), so a typo cannot reach a system node.
* **Credentials: a SAS rule.** `vars.key_name` (the authorization rule name, used literally)
  together with `vars.key` (the key: a reference, `env://` or `file://`, never a literal; one
  without the other is a load error). The token is put to the connection's `$cbs` node and
  refreshed before it expires, and the key is resolved on every put, so a rotated secret file
  applies at the next refresh. **Microsoft Entra ID is not supported** by this kind. For a broker
  that speaks
  AMQP 1.0 but not CBS, `vars.username` (a reference or a literal) with `vars.password` (a
  reference, never a literal) select SASL PLAIN instead; the two forms cannot be combined (Service
  Bus accepts CBS only on a SASL ANONYMOUS handshake) and neither at all means an anonymous
  connection, which only the local override may use.
* **The rendered action.** One action, one batch: the template renders `POST /` with a body of

  ```text
  POST / HTTP/1.1
  Content-Type: application/json

  {"messages": [{"value": …, "session": "orders-7", "properties": {"op": "upsert"}}, {"value": …}]}
  ```

  Message *i* takes the document key `keys[i]`: its `value` (one JSON value, serialized compactly
  into an AMQP Data section with `content_type: application/json` and a durable header; null is
  refused — render an empty object for a delete), its optional `session` and its optional
  `properties` (string to string: the application properties). A message carries `value`,
  `session` and `properties` only, and the messages' count must match the keys'. A `once` reset
  step has no keys, so its messages are keyless. A blank render sends nothing; a body that is not
  that JSON is refused.
* **Sessions.** `vars.session` is an optional JSON boolean (default `false`; other JSON types are
  refused at load). When true, it states that the entity takes sessions; then every message must
  render its `session` — the AMQP group id, what the entity groups by — or that one message is
  refused while its neighbours go through.
* **Size.** The most one message takes is the entity's maximum message size, 256 KiB by default,
  raised per target by `vars.max_message_size` to the entity's own limit (1 to 104857600 bytes:
  100 MiB, the biggest tier's). A `value` over it is refused on its own, before anything goes on
  the wire. The same number bounds the batch: with `fire_per = batch`, a `batch_max_bytes` above
  the target's limit does not load, and a batch the link's own limits will not take is halved and
  sent again, as for `kafka`.
* **Duplicate detection.** `vars.dedup` is an optional JSON boolean (default `false`; other JSON
  types are refused at load). When true, it gives every message the `MessageId`
  `hex(sha256(key + NUL + value))`, which is what the entity's own duplicate-detection window
  filters on. It is opt-in: a document that legitimately returns to an earlier value inside that
  window would otherwise be dropped as a duplicate.
* **Outcomes.** An `Accepted` disposition is the only answer that counts as sent: `expect` then
  sees, per message, `body` `{"entity": …, "message_id": …}` (no `expect`: met), and a message
  whose condition is not met is refused on its own. A `Rejected` whose condition is a verdict on
  that message — `amqp:link:message-size-exceeded`, `amqp:decode-error`, `amqp:invalid-field` —
  refuses that message alone. Everything else is transient, because nothing there says the message
  did not arrive: `Released`, `Modified`, a server-busy or throttling condition, a condition this
  kind does not know, a timeout with no disposition, a missing ack, a lost link. Only a positive
  verdict about a message costs that key a strike. The condition of a **closed link** is read the
  same way, whether it comes at the attach or on a link the broker takes away mid-batch, and the
  three that speak about the entity and not about one message — `amqp:not-found`, an entity that is
  not there, `amqp:unauthorized-access`, a claim that carries no right, and
  `com.microsoft:entity-disabled`, a switched-off entity, the three states
  [Microsoft's messaging-exceptions page](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-messaging-exceptions)
  describes and which the Azure SDKs refuse to retry — refuse the **whole target** once per
  attempt: the target creates no entities, holds no rights and cannot enable one. As for any
  refusal of a whole flush, nothing is struck there: the keys wait, with the refusal in
  `last_error`. Every other condition, at the attach or on a closed link, stays transient with the
  condition kept in `last_error`. A link lost *after* the sends is unknown, not refused: those
  deliveries are already on the wire, so the unanswered messages go transient and a message the
  peer had answered keeps its answer — a detach while answers are awaited ends the wait at once, on
  the link and not on the budget — and such a close refuses the target only while the batch holds
  no answer yet. A CBS reply that refuses the token (400, 401, 403 or 404: a malformed token, a
  wrong key or rule name, no right, an unknown audience, none of which a retry can fix) refuses the
  whole target the same way, as does a failed SASL PLAIN handshake; any other CBS reply (5xx, a
  malformed answer, 408 or 429) says nothing about the token and stays transient.
* **A settled send is not sent again.** A disposition the broker settles while the transfer is
  still on its way reaches the client, so the send is answered and that message is not re-sent:
  only an answer that really never came is the `no disposition within the target's …` timeout
  above. This is what the `fe2o3-amqp` 0.18 line the kind ships is for — the 0.14 one registered a
  delivery after its transfer frame had already left, and a disposition that arrived in that window
  was lost, so a message the entity had taken went out a second time. Nothing to configure: no
  `vars` field and no `expect` change is involved, and a reader that keeps the newest message per
  key is still the contract.
* **One send at a time.** One connection and one sender link per endpoint, held across actions
  behind the endpoint's lock, so one action at a time per endpoint (as `kafka` and `amqp` hold
  theirs) while different targets and rules run in parallel. Any failure that leaves the state
  unknown drops the connection: the next action reconnects, re-puts the token and re-attaches.
  Every step of an action is bounded by the target's `timeout_ms`, one budget per stage and no
  stage restarting another's clock: the socket's open gets its own, the CBS negotiation, the
  session's begin and the sender attach share the one that starts once the socket stands (the step
  still waiting when it runs out names itself — `no CBS reply within the target's time limit` for
  the token put, `opening the session and sender link of <endpoint> timed out after …` for a begin
  or an attach the broker never answers), a token refreshed mid-action gets its own for that one
  exchange with `$cbs`, and the sends and dispositions of a batch are timed against the per-action
  limit, which starts once the connection and the token stand.
* **Reset steps.** The kind only appends: a message sent cannot be recalled and the target cannot
  list keys, so a `for_each: stray` step does not load. Still allowed: `once` (one batch of
  keyless messages, an announcement for example), `for_each: snapshot` (every key sent again, as
  new messages) and `reset_requested`.
* **Contract.** The entity receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: a message can arrive twice (a retry after an answer that never came,
  a snapshot reset), so a reader keeps the newest message per key. Several changes of one key
  within the debounce window arrive as one message, and a delete is the key's last state.

### gRPC targets

`grpc` writes to a server of the gRPC protocol over HTTP/2: one action is one `lazywf.v1.Envelope`
of items written onto the target's one long-lived bidirectional stream, and the server's
`lazywf.v1.Acks` answer it item by item — the kind's answer is per item, not per action. The
contract is lazywf's own (`proto/lazywf/v1/lazywf.proto`: `Item`, `Envelope`, `Ack`, `Acks`, and a
`Sink` service whose one method takes a stream of envelopes and returns a stream of acks); a server
implements that signature under a service and method name of its own, which the endpoint's path
names. The client is `tonic` over lazywf's own TLS connector, so `grpcs://` gets the same CA bundle
and verify modes as every other kind and the image grows no second libcrypto.

* **The endpoint.** `grpc(s)://<host>[:port]/<package.Service>/<Method>`: exactly one per target
  (the engine holds one stream per endpoint), default ports 80 / 443. No credentials in the URL (an
  `@` is a load error: the bearer belongs in `vars.token`), no query string, no fragment, no
  bracketed IPv6 literal; the service and method are protobuf names. `grpcs://` is TLS: the `tls`
  column holds the modes as for `http`, and `disabled` on a `grpcs://` endpoint is refused.
  [LAZYWF_ALLOWED_HOSTS](#security) matches the host and `endpoint.url` holds the endpoint as it
  should be written.
* **The schema.** `vars.descriptor_set` is a `file://` reference to a protobuf descriptor set and
  `vars.item_type` names the message a document becomes — both are required, and a
  `descriptor_set` written any other way is refused ("a schema is a file, never a value in the
  database"). The set must hold the endpoint's service and method — whose signature is
  `rpc (stream lazywf.v1.Envelope) returns (stream lazywf.v1.Acks)` — and the item message, all
  checked when the rule loads; the rule's payload columns are checked against the item message's
  fields where they can be, and an item field no column covers is a warning. The vars an owner
  reaches for when the schema lives elsewhere — `schema`, `schema_ref`, `message`, `message_type`,
  `request_type`, `response_type`, `service`, `method` — are refused at load, naming the two this
  kind reads.
* **The mapping.** Protobuf's own JSON mapping, restricted to what a document is: a field name or
  its lowerCamelCase JSON name, a number into any numeric field, a string into a string, `bytes`
  (base64) or an enum, an object into a message or a map, an array into a repeated field. Anything
  else is refused with the field named — at rule load where the columns say enough to tell, at
  send time where they do not.
* **The rendered action.** One action, one batch: the template renders the `docs` array itself
  (no request line — anything that is not that JSON is refused as a body that is not the `docs`
  array), and lazywf reads that JSON back rather than shipping the rendered text — element *i*
  must be `{"key": "<the key>", "doc": {…}}`, `doc` becomes the item message field by field, and
  an element count that is not the key count, a `key` that is not the one the engine gave, or a
  missing `doc` is refused (document *i* is the item of key *i*). A blank render sends nothing.
* **Credentials.** `vars.token` is a bearer credential — a reference (`env://` or `file://`), never
  a literal — resolved on every call, so a rotated file applies without a reload, and sent as
  `authorization: Bearer …` marked sensitive, which keeps it out of the log, a `Debug` and a panic.
  Without it the call carries no `authorization` metadata.
* **Size and compression.** The largest message the server takes is `vars.max_message_bytes`
  (4 194 304 bytes by default, at least 64); with `fire_per = batch`, a `batch_max_bytes` above it
  does not load. Messages of at least `vars.compress_min_bytes` (1024 by default) are compressed:
  `vars.compression` is `auto` (the default; an unset or empty value also selects `auto` — zstd,
  stepping down to gzip and to identity when the server says it lacks the codec), `none` (alias
  `identity`), `gzip` or `zstd`; a pinned codec the server lacks does not step down: the flush is
  a moment whose message quotes the server's own words, so the target keeps the codec it was told
  and says who lacks it. Both byte settings accept an unsigned JSON integer or a string of digits;
  an omitted or `null` value selects the default.
* **The stream.** One long-lived bidirectional stream per endpoint, opened by the first flush that
  needs it and kept while it is healthy: nothing waits to fill a batch, sequence numbers restart
  at 1 with each stream, and up to 512 items / 8 MiB ride unacknowledged at a time (HTTP/2's own
  flow control beside them). An item is settled by the ack naming its sequence number, and only
  when its hash — xxh3-64 of the key and the encoded body — matches, so a stale ack from a dead
  stream confirms nothing. A stream that ends before an item is acknowledged leaves that item
  transient; the next flush reconnects (backoff from 100 ms, doubling to 30 s) and sends it again.
* **Outcomes.** An `OK` ack settles its key once the rule's `expect` agrees: the row it reads
  has `status` 200, `text` `ok` and `body` the acknowledgement's JSON (`seq` and `hash` as
  strings, `status` `OK` and the server's `reason`), so a rule can hold the server to its own
  answer. A `REFUSED` ack refuses exactly that key (its row is 400 / `refused`), a `RETRY` ack
  is that key's own moment, and an ack with no status or an unknown one says nothing —
  transient, never a strike. The whole call is refused only by a gRPC status that judges the
  request (`INVALID_ARGUMENT`, `NOT_FOUND`, `ALREADY_EXISTS`, `PERMISSION_DENIED`,
  `FAILED_PRECONDITION`, `OUT_OF_RANGE`, `UNAUTHENTICATED`) or, from a peer that answered plain
  HTTP rather than gRPC, by the statuses that are their own no (400, 401, 403, 409 and the
  404-family); everything else — 408, 425, 429, any 5xx, `UNAVAILABLE`, `DEADLINE_EXCEEDED`
  and the rest — is a moment. Only a positive verdict about an item can cost that key a
  strike.
* **Reset steps.** The kind only appends: a sent item cannot be recalled and the target cannot
  list keys, so a `for_each: stray` step does not load. Still allowed: `once` (whatever the
  template rendered goes out; its `key` fields are the server's deduplication label, and an item
  the server will not take fails the step), `for_each: snapshot` (every key sent again) and
  `reset_requested`.
* **Contract.** The server receives the latest state of each key, not a log of every change, and
  delivery is at-least-once: an item can arrive twice (a retry after an answer that never came, a
  snapshot reset), which is what the `key` and the hash are for — a server that has already
  stored a key may acknowledge the duplicate without processing it again. Several changes of one
  key within the debounce window arrive as one item, and a delete is the key's last state.

## Rules

`lazy_wire_fire_rule`

| column | meaning |
|---|---|
| `name`, `enabled` | identity and switch |
| `target` | a target's `name` |
| `selects` | zero or more queries: SQL separated by `;`, or a JSON array of strings or objects with a required string `sql` and optional `name` (default `select N`); unknown keys in an object are ignored after a load-time WARN naming the rule, the `selects` field path, the unknown key and the accepted `name` and `sql` keys. Each returns `_key` plus [path-named columns](#documents-from-path-named-columns) and uses `:keys` for the changed keys (`WHERE id IN (:keys)`). They run concurrently, each on its own connection |
| `snapshot_keys_sql` | returns every key (`_key`), for `for_each` reset steps |
| `template` | the action, [below](#templates) |
| `fire_per` | `batch` (one action per batch of keys; also the default for NULL or a blank value) or `key` (one per key; `docs` has one entry). The value is trimmed and case-insensitive. `amqp` and `smtp` take `key` only (one message / one mail per action: [AMQP targets](#amqp-targets), [SMTP targets](#smtp-targets)); `sqs`, `kinesis`, `lambda`, `eventbridge`, `sns`, `kafka`, `rabbitmq-stream`, `grpc` and `servicebus` answer per item ([SQS targets](#sqs-targets), [Kinesis targets](#kinesis-targets), [EventBridge targets](#eventbridge-targets), [SNS targets](#sns-targets), [Kafka targets](#kafka-targets), [RabbitMQ stream targets](#rabbitmq-stream-targets), [gRPC targets](#grpc-targets), [Service Bus targets](#service-bus-targets)) |
| `batch_max_keys`, `batch_max_bytes` | split a flush above these limits; zero is treated as unset for both. Bytes count the rendered action. Without `batch_max_keys`, a batch holds at most 10000 keys. `sqs`: `batch_max_keys` is required with `fire_per = batch` and holds 1 to 10, and in batch mode `batch_max_bytes` cannot exceed 262144 ([SQS targets](#sqs-targets)). `kinesis`: `batch_max_keys`
is required with `fire_per = batch` and holds 1 to 500, and `batch_max_bytes` cannot exceed
5242880 ([Kinesis targets](#kinesis-targets)). `eventbridge`: `batch_max_keys` is required with
`fire_per = batch` and holds 1 to 10, and in batch mode `batch_max_bytes` cannot exceed 1048576
([EventBridge targets](#eventbridge-targets)). `sns`: `batch_max_keys` is required with
`fire_per = batch` and holds 1 to 10, and in batch mode `batch_max_bytes` cannot exceed 262144, the topic's
`MaximumMessageSize`, which `vars.maximum_message_size` states up to 1048576
([SNS targets](#sns-targets)). `pubsub`: `batch_max_keys` is required with
`fire_per = batch` and holds 1 to 1000, and `batch_max_bytes` cannot exceed 10000000
([Pub/Sub targets](#pubsub-targets)). `kafka`: `batch_max_bytes` cannot exceed the target's
produce limit, the broker's `message.max.bytes` (1 MiB by default) raised by its
`vars.message_max_bytes` ([Kafka targets](#kafka-targets)). `rabbitmq-stream`: `batch_max_bytes`
cannot exceed the one stream frame a publish is, 1048576 (1 MiB; there is no var to raise it:
[RabbitMQ stream targets](#rabbitmq-stream-targets)). `grpc`: `batch_max_bytes` cannot exceed the
target's `vars.max_message_bytes` (4 194 304 bytes by default: [gRPC targets](#grpc-targets)).
`servicebus`: `batch_max_bytes`
cannot exceed the target's entity message size, 262144 (256 KiB) by default, raised by its
`vars.max_message_size` up to 104857600 ([Service Bus targets](#service-bus-targets)) |
| `debounce_ms`, `max_delay_ms` | defaults 1000 and 5000: fire when nothing was marked for `debounce_ms`, at the latest `max_delay_ms` after the oldest pending change. Zero `debounce_ms` is kept as zero; zero `max_delay_ms` becomes 1 ms |
| `reset_steps` | JSON array, [below](#reset-steps) |
| `reset_requested` | the operator's **request stamp**: `DATETIME(6) NULL`, written by the operator and never by the engine. The `UPDATE` row event that changes its value is one request (`SET reset_requested = NOW(6)`); an insert or a delete of the rule row is not one, and neither is a write that leaves it exactly as it was. A stamp nobody touched asks for nothing — the change is the request, not the value. Excluded from the rule's fingerprint, so stamping a rule rebuilds nothing and does not restart a running reset. A pre-0.4.0 install still holds the old `TINYINT` flag: one `ERROR` names the `ALTER` to run, and requests are served on the old column meanwhile — [Reset steps](#reset-steps) |
| `vars` | JSON object, `vars` in templates |

`:keys` becomes a list of parameters (padded to a power of two with the last key, so use it
inside `IN (…)`). Keys are strings; MySQL compares them with integer columns as numbers and still
uses the index. The key of a `binary`-family column is the UPPERCASE hex text of its bytes and each
of those parameters goes out as `UNHEX(?)`, so `WHERE code IN (:keys)` matches the binary column the
key came from ([key columns](#triggers)).

Unqualified table names in `selects`, `keys_sql` and `snapshot_keys_sql` resolve in the DSN's
schema; when the source tables live in another schema, qualify them (`FROM app.orders o`).

Registration problems are reported, not fatal. A rule whose selects, template or target are broken
keeps marking keys (its position holds) and fires them once fixed. One path written by two selects
is such a problem. A rule whose **triggers** cannot mark keys is the other half of it: it freezes
where it stands, marking nothing with its position held, and says why on `/status`, in
`lazy_wire_fire_status.last_error` and in one `WARN` (`rule cannot mark keys: …`) instead of
delivering half of what it was asked to ([Triggers](#triggers)).

## Triggers

`lazy_wire_fire_trigger`

| column | meaning |
|---|---|
| `id` | auto-increment identifier; the trigger cited in errors |
| `rule` | the rule whose keys it marks; many triggers may feed one rule |
| `enabled` | switch, default 1 |
| `source_table` | `table` (the tool's schema) or `schema.table` |
| `on` | which events: `insert`, `update`, `delete` (or `*` / `all` for everything), default all |
| `changed_columns` | optional list: only updates that change one of these columns |
| `key` | template over the row image giving the key; one key per line. `{{new.id}}`, `item_{{old.item_id}}` |
| `keys_sql` | alternative (or in addition): a query with `:old.<col>`, `:new.<col>` or `:row.<col>` parameters returning `_key` rows, e.g. the parents of a child |

An insert looks at the new image only and a delete at the old one only. `old` and `new` both name
the image being looked at, so on a delete `{{new.id}}` gives the deleted row's id; an update is
rendered for both images, so a key that moved marks the old and the new key. A line referring to
a NULL column marks nothing. Simple templates (text and `{{new.col}}`) skip Handlebars entirely;
others get `old`, `new`, `row`, `op` and `table`.

The same holds for `keys_sql`: `:old.<col>`, `:new.<col>` and `:row.<col>` all bind the image
being looked at, so on a delete they bind the old row's values, and an update runs the query with
the old image and with the new one. `keys_sql` runs at flush time, once per distinct statement and
ordered parameter set within the rule's flush, across the rule's triggers, after the changes are
visible. Several triggers sharing one lookup statement and parameters cost one query. It reads the
current state: for a delete, rows already gone are not found (have a trigger on that table too).

A key names one document at the target, so the columns it is built from must be ones lazywf can
read exactly: `CHAR`/`VARCHAR`/`TEXT` in the utf8mb4 family or `ascii` (their bytes are valid
UTF-8 by the server's promise, so they decode byte for byte) and in `latin1` — MySQL's own
`latin1`, which is Windows cp1252, decoded by its table, so a `VARCHAR CHARACTER SET latin1` key
of `É` matches the row it names — the integer types, `DECIMAL`, `FLOAT` and `DOUBLE`,
`DATE`/`TIME`/`DATETIME`/`TIMESTAMP`/`YEAR`, `BIT` (rendered as the integer it holds), `JSON`,
`ENUM` and `SET`; and the `binary` family, which keys on the hex text of its bytes (the first
bullet below). A key column the catalog answers otherwise is refused before it can mark a wrong
key:

- A column of the `binary` charset — `BINARY`, `VARBINARY` or the `BLOB` family, which is also what
  a text type declared `CHARACTER SET binary` becomes on both servers — carries its key as the
  UPPERCASE hex text of its bytes, exactly what SQL's `HEX()` returns for it. No charset defines
  those bytes, so hex is the only text that names them exactly, and it is the key everywhere
  downstream: the dedup buffer, the document key at the target, what a key template renders, and the
  `keys` and `docs[].key` of the payload. Every `:keys` of the rule's statements goes out as
  `UNHEX(?)`, so the user's own `WHERE code IN (:keys)` matches the column the key came from and the
  `_key` the statement returns comes back as the same hex text. The columns a `keys_sql` BINDS travel
  the same way: the `?` of a `binary`-family parameter becomes `UNHEX(?)` when the route is built.
  The column has one spelling, not two: its value is that hex text too wherever it reaches a
  text — in a `doc` from a select, or in the `row`, `old` and `new` a template is given — and
  never a lossy decode of the bytes. A document therefore reads back as the row it came from, and
  two rows whose bytes differ only where no charset could read them keep two documents and two
  `changed_columns` answers.
- An opaque type (the `GEOMETRY` family, `VECTOR`) cannot carry a key at all: its bytes do not
  survive the trip over the binlog at all, and the lossy UTF-8 decode turns every impossible byte
  into a replacement character, so two rows can share a key and one row's `DELETE` removes another
  row's document. The trigger is refused when the table's route is built: it marks nothing — no
  document, no delete — and is warned about once; the rule's `last_error` names rule, table, column
  and type, and the way out: a plain text column the application keeps, written as hex —
  `code_hex CHAR(64)` filled with `HEX(code)`, and a key over it. Where the server's images do carry
  generated columns (MySQL, Percona, MariaDB before 11.4, and the MariaDB patch lines that write
  them) a `STORED` `HEX` projection works too — `code_hex CHAR(32) AS (HEX(code)) STORED`; on a
  server whose images run short, the rows that leave it out are refused as described below, so the
  plain column the application keeps is the one read everywhere.
- A key that is half such bytes and half text is refused the same way, at the route: the trigger
  marks nothing and the reason is the rule's `last_error`. A trigger whose keys are of the other
  kind from another trigger of the SAME rule, on this table or another one, is refused where the
  rule is **loaded**, because that contradiction is a fact about the configuration and not about a
  row: one flush hands a rule's whole batch of keys to one statement, which binds every `:keys` of
  it either as `UNHEX(?)` or as plain text, and the half that does not fit its answer matches no
  row — so its `DELETE` removes another row's document. Such a rule freezes where it stands: its
  position holds, it marks nothing, one `WARN` says `rule cannot mark keys: …`, and `/status` and
  `lazy_wire_fire_status.last_error` carry the reason, which names both sides by trigger id and
  fully qualified table — the hex side first, each side ordered by id, so the line reads the same
  whatever order the triggers were written in (`the rule's triggers name both kinds of key: …`).
  A rule therefore keys on bytes, or on text, never on both. Where the load's catalog read could
  not answer for a table, this refusal falls back to the route, which refuses the single trigger
  contradicting the answer the rule recorded: the trigger that keeps marking keys is always one
  its own table is right about, so what is lost is a stale document, never a wrong delete.
- A key column whose bytes are in a charset lazywf has no table for (`latin2`, `gbk`, `ujis`, …),
  or in none the catalog named at all (a privilege gap, a table the catalog does not list, a race
  with DDL), is refused per row at its decode: such a row marks nothing — neither a lookup, a
  document nor a delete goes out for it — while the rest of the table is unaffected; the refusal is
  warned about once per rule and trigger, and the rule carries the reason as its `last_error`. A
  value that really holds a replacement character keeps its own key: its bytes are valid UTF-8, so
  the character is the row's, not the decoder's. A `binary`-family key is never asked this: its hex
  text no decoder made.

These refusals ask, of each trigger, the columns it names its keys with — the `Seg::Col` names of
a `Simple` key, the names a Handlebars key makes inside its `{{ }}` tags, and the `_key` column a
`keys_sql` returns, since that key joins the same buffer — and the columns a `keys_sql` BINDS as
well wherever the refusal is about the bytes rather than the naming: a bound parameter of an opaque
type is refused with the trigger, and a bound value whose bytes no charset decodes stops that row's
query, since it would reach the statement as replacement characters and answer with another row's
`_key`. The one thing bound columns never decide is the kind — hex or text — which the key's own
columns and the returned `_key` settle alone: each bound value goes out through the placeholder of
its own kind (`UNHEX(?)` for the bytes of a `binary`-family column). `changed_columns` are never
asked (they only compare two images of the same row). Each refusal fires only on what the catalog
answered: a column whose charset or type was never read passes, rather than have a guess stop a
working rule.

A server can also hand over an `UPDATE` or `DELETE` image that holds **fewer values than the table
has columns**: some MariaDB patch lines leave generated columns of either kind (`VIRTUAL` or
`STORED`) out of those images while the table map still names them, and a session that sets its own
`binlog_row_image=MINIMAL`, or a partial-JSON image, comes up short for reasons that have nothing to
do with generated columns. Which of these an image is gets decided from the event, never from the
server's version string — its value count against the layout, and the **present-columns bitmap** the
event itself carries, which says the table column every one of its values stands in. Where that bitmap
proves the columns it omits are exactly the table's generated ones, in column order, every value the
image holds is read as the column it belongs to and the trigger marks
its keys as usual, including a plain column standing behind the first generated one, whose value the
image does carry. Any other short image says nothing about what it left out, and none of its values
is read as a named column.

What a short image cannot answer is refused **per row**, not at load: a trigger that reads one of
the columns the image does not carry — in `changed_columns`, in the key or as a `keys_sql`
parameter — or whose Handlebars key can render the whole row has that row refused for that trigger
before anything is counted: no key, no `keys_sql` lookup and no delete. The rows the server did
describe go on untouched; the refusal is warned about once per rule and trigger, the way an
unreadable key's bytes
are, and the rule carries the reason as its `last_error` (so on `/status` and in
`lazy_wire_fire_status`):

- a column the image leaves out, where its own bitmap says the gap is the generated columns: `trigger <id>: \`<schema>.<table>\` reads \`<column>\`; this server's row images of this table came up short — they hold fewer values than the table has columns, and the generated column \`<generated>\` (VIRTUAL or STORED) is what they leave out — so lazy-wire-fire cannot read that column of this row and marks nothing for it: no key, no \`keys_sql\` lookup and no delete goes out (move \`<generated>\` after every column this trigger reads, and the row is readable again)`
- the same sentence for a key that reaches for the row as a whole, which says `renders the whole row, so it may read any of its columns` where the one above says `reads \`<column>\`` — a bare `this`, `new`, `old` or `row` can name any column, so the whole row is what it cannot be given;
- an image that cannot be accounted for at all — a `MINIMAL` image's subset, a partial update's changed columns, a table map that no longer matches the layout — which blames no generated column it was never told about: `… and their own bitmap leaves out columns other than the generated columns this table was told of, and so no value of this row can be read as the column it stands in — so lazy-wire-fire reads nothing of this row and marks nothing for it: no key, no \`keys_sql\` lookup and no delete goes out (write the whole row in its images, and the row is readable again)`

The two ways out are the ones those sentences name: stand the generated column after every column the
rule reads, or write the whole row in its images. Making it `STORED` is not one of them, since a
server that omits generated columns omits both kinds. A short image is never read by position: behind
the gap the values are dense, so reading positionally hands every column after it its neighbour's
value — a key built from the wrong column, and a `DELETE` that removes another row's document, which
is exactly what this guard replaced. Measured on 2026-12-01: MariaDB 11.4.13, 11.8.9 and 12.3.3 leave
those columns out of their `UPDATE` and `DELETE` images, while 11.4.14, 11.8.10, 12.3.4, 13.1.2 and
13.2.1-rc write them; so do MySQL, Percona and MariaDB before 11.4, whose images are complete and
whose rules are therefore refused nothing.

### Foreign key cascades

Whether lazywf sees the changes a foreign key's `ON DELETE CASCADE` (or `ON UPDATE CASCADE`,
`SET NULL`) makes in a child table depends on whether the server writes them to the binary
log:

- MySQL 8.0 / 8.4: not logged — "the cascading deletes are handled internally by the InnoDB
  storage engine, which means that none of the changes are logged" (§17.19 "InnoDB and MySQL
  Replication",
  [8.0](https://dev.mysql.com/doc/refman/8.0/en/innodb-and-mysql-replication.html),
  [8.4](https://dev.mysql.com/doc/refman/8.4/en/innodb-and-mysql-replication.html)).
- Percona Server 8.4: not verified.
- MariaDB: not logged — "cascading deletes or updates based on foreign key relations are an
  internal mechanism, and are not written to the binary log"
  ([Replication and Foreign Keys](https://mariadb.com/docs/server/ha-and-performance/standard-replication/replication-and-foreign-keys));
  [MDEV-38243](https://jira.mariadb.org/browse/MDEV-38243) adds an opt-in session variable
  `rpl_use_binlog_events_for_fk_cascade`, default `OFF`.
- MySQL 9.6 and later: logged by default — as of 9.6 the SQL layer handles InnoDB foreign keys
  by default (`innodb_native_foreign_keys` default `FALSE`), and "SQL-layer cascades generate
  row events for affected child tables"
  ([9.7 §15.1.25.5](https://dev.mysql.com/doc/refman/9.7/en/create-table-foreign-keys.html));
  with `innodb_native_foreign_keys=ON` the cascades stay in InnoDB and "do not generate
  separate row events"
  ([26.10 §19.5.1.37](https://dev.mysql.com/doc/refman/26.10/en/replication-features-foreign-keys.html)).

Where the child changes are not logged, only the parent's change reaches lazywf:

- a document keyed by the parent (one per parent row, the children included by the rule's
  select) stays correct: the parent's change marks its key, and the select reads the current
  state, where the children are already gone;
- a document keyed by the child (one per child row) goes stale: the child table's trigger
  never sees the cascaded change, and `keys_sql` on the parent cannot list the children
  either — it runs at flush time, after the changes are visible, when they are already gone
  (the last paragraph above).

Workarounds: a rule triggered on the parent's deletes whose template removes the children by
parent id in the target (OpenSearch / Elasticsearch: `_delete_by_query` on the parent field;
a SQL target: `DELETE … WHERE parent_id = …`); a reset step with stray cleanup
([Reset steps](#reset-steps)); or deleting the children explicitly in the application, so
each delete is binlogged.

## Documents from path-named columns

The rows of all selects for a batch are merged by `_key`:

| column name | in `doc` |
|---|---|
| `name` | top-level field |
| `price.final` | nested field |
| `array[1].value` | element 1 (0-based) of an array, then a field |
| `category_ids[]` | collect: every row of the key appends its value, in row order |
| `items[].sku`, `items[].qty` | collect objects: one element per row |
| `_path`, `_value` | sets the path held in `_path` to `_value`, one row per field (`tags[]` appends) |
| `_op` | `delete` marks the key deleted. When any select has an `_op` column, a key no select returns is deleted too |
| `name:json` | the value is JSON text and is parsed (MySQL `JSON` columns always are) |

* A select row whose `_key` is not one of the batch's keys is ignored: a select cannot add keys.
  To update a parent when a child row changes, map the child to the parent key on the trigger side
  with `keys_sql`.
* One owner per path: a path written by two selects is a registration error.
* NULL means empty: a scalar becomes `null`; a NULL collect value is dropped, so an empty set is
  `[]`. To report "nothing left", return one row of NULLs for the key (a `LEFT JOIN`).
* Values: integers and floats are numbers, `DECIMAL` keeps its exact digits (`12.50`), dates are
  `YYYY-MM-DD[ HH:MM:SS[.ffffff]]`, strings are text, and the bytes of a `binary`-family column are
  the UPPERCASE hex text SQL's `HEX()` returns for them — the same spelling their key carries, so a
  document reads back as the row it came from ([key columns](#triggers)).

## Templates

Handlebars, never HTML-escaped. Context:

| variable | content |
|---|---|
| `keys` | the batch's keys |
| `docs` | per key `{key, doc, op}`; empty when the rule has no selects (the keys are the data) |
| `rule` | the rule name |
| `target` | `{name, vars}` (vars without credentials) |
| `vars` | the rule's vars |
| `endpoint` | `{host, port, url}` (redis and the SQL targets also `db`; `amqp` also `vhost`; `sqs` also `queue` and `region`; `kinesis` also `stream` and `region`; `lambda` also `function`, `qualifier`, `invocation` and `region`; `eventbridge` also `bus` and `region`; `sns` also `topic`, `topic_arn`, `region` and `fifo`; `pubsub` also `project` and `topic`; `kafka` also `topic` and `brokers` (one `{host, port}` per broker); `rabbitmq-stream` also `vhost` and `stream`; `servicebus` also `entity`; `grpc` also `service`,
`method` and `item_type`) of the endpoint the action goes to. For an endpoint whose URL is a reference these three are the origin only — `url` is `https://hooks.example.test/…` and nothing below the origin reaches a template ([secret http endpoints](#secret-http-endpoints)) |
| `reset` | inside reset steps `{step, keys}` (stray steps: the stray keys; list templates also `next`, `page`); `null` otherwise |

Inside `{{#each}}` / `{{#with}}` the names above still mean the top level (as with Handlebars.js
compat mode), so `{{target.vars.prefix}}` works inside `{{#each keys}}`. A field of the current
element with one of these names is `this.<name>`.

Helpers: `join list [sep]` (an array is joined; any other value is rendered as text, and an
omitted separator defaults to a comma), `upper`, `lower`, `regex_escape`, `url_encode`,
`json [v]`, `yaml [v]` (the value as a YAML document: block style, two-space indents, the
value's own key order, no `---` header; an omitted value is `null` for either helper), `base64 s`
(the standard base64 alphabet, padded: a Kinesis record's `Data`, a Pub/Sub message's `data`),
`replace s regex [replacement]` (an omitted replacement is empty), `add a b` (the sum of two
whole numbers, including decimal strings; a value that is not one is an error rather than a
blank; it numbers the entries of an `sns` batch, `…member.{{add @index 1}}`), `redis_quote s…`
(its arguments concatenated, as one Redis argument), `sql_quote [v]` (an omitted or `null` value
gives `NULL`), `sql_ident name` (a nonempty name is required; in the dialect of the rule's target:
PostgreSQL for `pgsql`, MySQL otherwise), plus the built-ins `if`, `unless`, `each`, `with`,
`lookup`, `eq`, `ne`, `gt`, `lt`, `and`, `or`, `not`, `len`. String literals in templates take
JSON escapes: write `"\\d"` for the regex `\d`.

**`{{yaml v}}`** writes its argument as a YAML document, for a body: an empty object or list is
`{}` or `[]`, an object's entries are one per line and a nested block indents two spaces, a
list's items take a `- ` at the item's column. It is the one helper whose output the escape
function does not touch, and `{{yaml doc}}` and `{{{yaml doc}}}` render the same document: a
document is multi-line by nature, and the helper keeps every control character of the data
inside an escaped double-quoted scalar, so the only raw line breaks in its output are YAML's own
structure. The read-back is guaranteed: a string that a YAML 1.1 or 1.2 reader could resolve as
a number, a boolean (`y`, `no`, `on` among them), a null or a date (`2026-11-07`,
`2026-11-07 10:00`) goes out double-quoted, so the receiver gets the document's values with their
types (a `DATE` column reaches the template as a string and comes back a string, not a date), a
float carries the dot and the exponent sign a 1.1 reader needs (`1.0e+20`, not the `1e20` JSON
prints), and a key whose written form — quotes and `\n` escapes counted, not the raw key —
passes 1024 characters goes on its own line in the explicit `? key` / `: value` form: a reader
refuses the `:` right after a key that long, quoted or not, so such a key cannot share its line
with its value. Use it in a body only: elsewhere a line break is not data, so in a request line,
a header, a mail header or a one-line command the document's lines would arrive as extra headers,
extra arguments or a refusal — put `{{json doc}}` or a single value in those places. The template
writes the body's `Content-Type` itself (`application/yaml`), as it does for a JSON body: the tool
adds no content type to an http request.

What a template renders:

* **http**: the raw request: request line (any method, `HTTP/1.1` optional), header lines, blank
  line, optional body. The tool sets `Content-Length`, adds `Host` (unless given), `User-Agent`
  and the authentication. Blank output sends nothing.
* **redis**: one command, split like `redis-cli` arguments (`"…"` with `\n`, `\"`, `\xHH`;
  `'…'`). `redis_quote` makes any string a safe argument. Blank output sends nothing.
* **mysql / pgsql**: one SQL statement. Blank output sends nothing.
* **amqp**: one message: `PUBLISH /<exchange>/<routing-key>`, a `Message-Id` header (the key), a
  blank line, a JSON body. Blank output sends nothing.
* **smtp**: one mail: the header lines (`From`, `To`, `Cc`, `Subject`, `Reply-To`,
  `Content-Type`), a blank line, the body; the envelope comes from `From`, `To` and `Cc`
  ([SMTP targets](#smtp-targets)). Blank output sends nothing.
* **lambda**: the Invoke payload only (one JSON value); the tool writes and signs the request.
  Blank output sends nothing.
* **pubsub**: the raw request as for `http`, but only the topic's `:publish` path is sent
  ([Pub/Sub targets](#pubsub-targets)). Blank output sends nothing.
* **kafka**: `POST /` with the `{"records": […]}` produce body (record *i* takes key *i*); the
  tool groups the records by partition and produces them
  ([Kafka targets](#kafka-targets)). Blank output sends nothing.
* **rabbitmq-stream**: `POST /` with the `{"records": […]}` publish body (record *i* takes key
  *i*, with its `routing_key` for a super stream); the tool publishes the batch — a super
  stream's records grouped per partition stream — and awaits the publish confirm of every
  record ([RabbitMQ stream targets](#rabbitmq-stream-targets)). Blank output sends nothing.
* **eventbridge**: the raw request as for `http` — the `PutEvents` call — whose `Entries` are
  checked before the request is signed and sent
  ([EventBridge targets](#eventbridge-targets)). Blank output sends nothing.
* **sns**: the raw request as for `http` — the form-encoded `PublishBatch` call — whose
  entries are checked before the request is signed and sent
  ([SNS targets](#sns-targets)). Blank output sends nothing.
* **servicebus**: `POST /` (any other request line is refused) with the `{"messages": […]}` batch
  body (message *i* takes key *i*); the tool opens the connection and the sender link, puts the
  SAS token to `$cbs` and sends the batch, awaiting a disposition per message
  ([Service Bus targets](#service-bus-targets)). Blank output sends nothing.
* **grpc**: the `docs` array itself, and nothing else — element *i* is the `{"key": …, "doc": …}`
  of key *i*; the tool reads that JSON back, encodes each `doc` onto the target's item message
  with the descriptor set's own schema, writes the envelope onto the target's stream and lets the
  server's acknowledgements answer it (a request line or header lines in the render are refused:
  there is no request to parse — [gRPC targets](#grpc-targets)). Blank output sends nothing.

## Reset steps

A JSON array, run in order; a failed step is retried, and the next one never starts before it
succeeded. They run when continuity is lost (first start, purged binlog, another server whose GTID
state does not cover what the instance consumed, a new rule, a watched table replaced without row
events) or when the operator changes `reset_requested`, in the background
while streaming continues. A rule enabled again replays the binlog from where it stopped instead,
and resets only when that part of the binlog was purged. A server 1236 on the binlog dump resets
only when its own message says the requested position cannot be served: a purged or missing
binlog file, a position outside the file, or GTIDs the position needs are gone. Any other 1236
keeps the position: the dump is retried with the capped backoff, the server's message is logged
as a WARN and shown as `stream_error` on `/status` until the stream delivers events again
([Status](#status)). An event this build cannot decode is kept the same way — the position stays,
nothing is skipped, and every round reads it again on the same capped ladder (500 ms doubling to
5 s) rather than the 200 ms a stream that is moving earns, since every connect ends on the same
refusal. It is not a source fault and it starts no reset: the reader waits for a build, not for the
server. One WARN line names the stuck position, said again when the reader moves to a new stuck
position or after the stream has delivered events again. What the reader cannot decode in the rows
of a watched table is fatal: the process exits at once on one ERROR line naming the kind, the
position, the table when the bytes name one, fixed guidance and the numeric event metadata (event
type, table id and event size), rather than the decoder's own text, and every restart comes back to
the same bytes — the instance stays down until a build that decodes them ships. The decoder's full
error chain is logged only at DEBUG; when reporting a decode bug, set `RUST_LOG` with debug for the
binlog target (for example `RUST_LOG=lazyview::binlog=debug`) to capture it. An
interrupted reset continues at its saved step after a restart when the rule kept its binlog
position (see below), and a reset interrupted by disabling the rule is not dropped: it is taken up
when the rule is enabled again, and its steps run from the first one — only a fresh process takes
a run up at a later one.

One thing decides both resumes, and it is the rule's `running:` line rather than the reason the run
started. A process that dies mid-steps comes back at the step that line records, whether the walk
served the operator's request or started on its own (continuity lost, a new rule, triggers working
again after an error), on a boot where the rule kept its binlog position: the steps before the
interrupted one had every batch come back answered, so the target confirmed their keys and they are
not sent again, and the step it died in runs again from its own beginning, at-least-once like every
step (the keys still to send lived in memory and died with the process). Nothing after that step is
lost by skipping the earlier ones either: a rule's saved position never runs ahead of what the target
has not yet seen (`rule_pos` is floored at the oldest unflushed mark), so the boot's own replay
covers everything above the resumed step. What vouches for the two runs being the same reset is the
`fp<8 hex>` token a `running:` line carries beside the step counter: a short digest of the rule's
fingerprint — the fixed string the built rule keeps, made of its definition and its target's and of
nothing else (its steps and their listing SQL, the templates, the selects, the batch sizes and the
timings, the rule's own `vars`, values included, and the target: its name, kind, endpoints without
their userinfo, TLS, timeout and `expect`, and its `vars` by name, not by value). The rule's name
and its `enabled` and `reset_requested` are not in that string, and neither are its triggers. So
editing the rule while the process was down — any part of what that string holds — starts the walk
over from step 1, and so do a line an older version wrote without the token, a line whose token
digests a different definition, and a run that never reached a step (`pending:`). A target var's
value is not among those parts (a var can hold a credential, and rotating one must not re-walk the
table), so changing one neither restarts a running reset nor stops a restart from resuming one: when
the new value changes what is sent, stamp `reset_requested` again. A rule that starts the boot
without a
usable position re-syncs from step 1, as it does for any lost position, and a rule enabled again
still runs its steps from the first one. The new process logs
`reset steps resume at step N: the saved run was this def's and the rule kept its position`.

The request rides the binlog, not the config poll: what asks is the `UPDATE` row event that changes
`reset_requested`, applied when its transaction commits through the same gate as the keys, so one
request is served once per binlog position. The engine never writes that column, or either of the
other configuration tables — nothing clears a stamp, so nothing can erase a second ask, and a write
to a configuration table by the engine is a bug to report
([the account](server-setup.md#account)). Four answers, none of them fatal:

* **nothing is running** — the rule walks its steps from the first one;
* **the run being resumed is the one this request started** — the event is the replay of the write
  that began it, so it joins that run at its recorded step instead of buying a second walk: one
  request is one walk, and the line says
  `reset steps resume at step N: this request's run is the one the crash interrupted`. A request the
  saved position has already passed is not replayed at all, and the run carries on either way;
* **another run is in flight** — the request is not folded into it: it waits in memory only, and the
  steps run once more when that run is gone, which the log says as
  `reset requested while a reset is running: the steps run once more when it finishes`. A run that
  already serves this request is left to finish;
* **the rule has no `reset_steps`, cannot build its actions, or is gone from the config** — the
  request asks for nothing; the first two say so in a WARN naming the rule, the third in silence.
  For a rule with no `reset_steps`, that WARN is
  `reset requested; the rule has no reset_steps, so the request asks for nothing; add reset_steps before requesting a reset`.

Two writes ask for nothing: an insert or a delete of the rule's row (a rule coming in runs its own
first walk, and one going away has nothing left to reset), and a write that leaves the value exactly
as it stood, which makes no row event at all in `ROW` format. An operator who stamped a rule during a
run and wants a further walk stamps it again once the rule's `reset_state` says `done`.

```json
[
  {"once": true, "template": "PURGE / HTTP/1.1\nX-Tags-Pattern: .*\n"},
  {"for_each": "snapshot"},
  {"for_each": "stray", "list_template": "…", "keys": "JSON_EXTRACT(body, '$.hits.hits[*]._id')",
   "next": "JSON_EXTRACT(body, '$.hits.hits[last].sort')", "template": "…"}
]
```

Each step object selects its kind with `kind` (`once`, `snapshot` or `stray`), `for_each`
(`once`, `snapshot` or `stray`), or `once` set to any JSON value other than `false` or `null`.
Selector names are case-insensitive. `kind` takes precedence over `for_each`, and `for_each` over
`once`. `name` is optional and defaults to `step N`; unknown keys in the kind-specific step object
are ignored after a load-time WARN naming the rule, the `reset_steps` field path, the unknown key
and the accepted keys for that step kind.

* `once`: one action from `template`.
* `for_each: snapshot`: every key of `snapshot_keys_sql`, in batches, through the rule's selects
  and its template (or the step's `template`).
* `for_each: stray`: pages through the target's keys with `list_template` (context
  `reset.next`: the previous page's `next` value, `null` first; `reset.page`). `keys` and
  `next` are SQL expressions over the listing response, the row `r` of [`expect`](#targets)
  (a SQL target's listing gives its rows as a JSON array in `body`): `keys` the page's keys (a
  JSON array, one value, or NULL for none), `next` the cursor. JSON results (`JSON_EXTRACT`) are
  read as JSON, other text as a string. Paging stops when the cursor is NULL, `null` or `0` /
  `"0"` (Redis `SCAN`), when an http page brings no new keys, or when a non-http cursor repeats.
  The keys missing from the snapshot, read after the listing, are rendered with op `delete`
  (`reset.keys` holds them), per endpoint. Keys marked while the step runs are never treated as
  strays.
* An append-only kind (`sqs`, `kinesis`, `eventbridge`, `sns`, `amqp`, `smtp`, `pubsub`, `kafka`,
  `rabbitmq-stream`, `grpc`, `servicebus`)
  refuses a `for_each: stray` step at load (a sent message cannot be recalled), `lambda` refuses
  one too (a function cannot list what it was invoked with), and `pubsub` a step that does anything
  but publish. The four AWS kinds that can purge — `sqs`, `kinesis`, `eventbridge` and `sns` —
  carry a purge out rather than refusing it (a queue's `PurgeQueue`, a stream's `DeleteStream`, an
  event bus's `DeleteEventBus`, a topic's `DeleteTopic`): an operator may empty what the rule has
  sent, and the load says what that costs in one WARN per such step, naming the rule, the step,
  the kind, the action and what the action drops. It is said once for a rule and not on every
  config poll: a new rule, an edit that moves its steps, and a rule that comes back after being
  off all say it ([SQS targets](#sqs-targets), [Kinesis targets](#kinesis-targets),
  [Lambda targets](#lambda-targets), [EventBridge targets](#eventbridge-targets),
  [SNS targets](#sns-targets), [AMQP targets](#amqp-targets), [Pub/Sub targets](#pubsub-targets),
  [RabbitMQ stream targets](#rabbitmq-stream-targets), [gRPC targets](#grpc-targets),
  [Service Bus targets](#service-bus-targets)).

| listing | `keys` | `next` |
|---|---|---|
| OpenSearch / Elasticsearch 7, `search_after` by `_id` | `JSON_EXTRACT(body, '$.hits.hits[*]._id')` | `JSON_EXTRACT(body, '$.hits.hits[last].sort')` |
| Elasticsearch 8, scroll | `JSON_EXTRACT(body, '$.hits.hits[*]._id')` | `JSON_EXTRACT(body, '$._scroll_id')` |
| Redis `SCAN` | `JSON_EXTRACT(body, '$[1]')` | `JSON_EXTRACT(body, '$[0]')` |
| a SQL target, `SELECT id … ORDER BY id LIMIT 1000` | `JSON_EXTRACT(body, '$[*].id')` | `JSON_EXTRACT(body, '$[last].id')` |

## Status

`lazy_wire_fire_status`, one row per instance and rule, plus `rule = '*'` for the instance:

| column | meaning |
|---|---|
| `binlog_file`, `binlog_pos` | every action for changes before this point met `expect`. `*`: where the stream resumes. The position is a transaction boundary: the end of the last event that closed a transaction (`Xid`, `XA PREPARE`, `COMMIT` / `ROLLBACK`, a statement on its own), never the position of a statement inside one — the events that open a group differ per server, the ones that close it do not, so the boundary is the same rule whether GTIDs are on or off |
| `binlog_cursor` | `*` only, and `NULL` on every rule row: the instance's cursor — the saved position and the set of transactions the instance consumed through it, as one value `file:pos[g=…]`, in the source's own grammar (`uuid:1-5,…` on MySQL and Percona, `domain-server-seq,…` on MariaDB). A start on a **different** server resumes by that set when the new server holds every transaction in it and no rule stands behind that position, instead of every rule losing continuity; `NULL` reads "no set" and resumes by file and position, as it did before the set existed. It is written only where the position the set describes is the position being saved, so a row never carries a set belonging to another point, and a cursor too long for the column is refused, naming the column, rather than stored shortened. `lazywf` adds the column at start; where the account cannot run the `ALTER` it runs with that column named in no statement at all — [Resuming on another server](#resuming-on-another-server) |
| `lag_ms` | the instance row (`rule = '*'`) carries the **reader's** distance behind the server in ms: the age of the newest event it has read or of the last heartbeat, whichever is newer, on the **source's** clock, and `0` while the dump is proven caught up. A rule row carries the age of that rule's oldest change not yet confirmed, on this host's clock, and never less than the reader's own distance. Both are gauges, not claims — they age while the dump is merely reconnecting, an idle source that went away included, since the caught-up claim goes down with the round that read it and the figure then ages from the last heartbeat — and the table is not where to watch them: a row is written only when its content — its position, reset line or error — has changed, between transactions, on a control connection that answers, and `lag_ms` is in none of that decision, so the value standing in the table is the value at the row's last write (an idle instance writes nothing at all). The live figure is on `/status` and the `lazywf_*` metrics, republished from memory every `LAZYWF_STATUS_MS`, inside an open source transaction and while the heal path holds the gate parked alike |
| `reset_state` | `none`, `pending: <reason>`, `running: step i/n fp<digest> <step>: …`, `done: <time>`, `missing: <reason>` (continuity lost, the rule has no reset steps). The `fp…` token beside the step counter digests the rule's definition and its target: only a line whose token matches the rule as it is loaded now lets a restart take that run up at that step, asked for or not. **A `missing:` line is a finished line, not a busy one**: the engine counts a run unfinished only while the line begins with `pending:` or `running:`, and reads `none`, `done:` and `missing:` as states that ask for nothing — so a watcher waiting for a rule to be caught up gates on those two prefixes and never on `reset_state != 'none'`, which waits forever on a rule without `reset_steps`: such a rule sits at `missing: first start` for life — [Reset steps](#reset-steps) |
| `last_error`, `last_error_at` | the last failure, and the reason a rule cannot work: a broken select, template or target, or, when the rule's own row is fine and its triggers cannot mark keys, the trigger refusal — a rule frozen by its triggers says why here and in the log (`rule cannot mark keys: …`) instead of only stopping ([Triggers](#triggers)) |
| `server_identity` | `*` only: the server the positions belong to. It moves with the first position this server itself read, so a position inherited from another server is never claimed as this one's — [Resuming on another server](#resuming-on-another-server) |
| `updated_at` | the time the row last **changed**, not a heartbeat. A row is rewritten when what it carries moved — its position, `reset_state`, `last_error` and `last_error_at` on a rule row; its position, `server_identity` and its cursor on the instance row (whether the row carries a cursor at all, and the `file:pos` that cursor's text embeds) — and by the two saves that write every row whole: the run's first one, and the shutdown save. `lag_ms` gates nothing, being a gauge that ages while the dump is merely reconnecting; its value is written afresh by any write made for another reason. An idle instance writes no rows at all, so an old stamp on a quiet, healthy row is normal and never means an instance that stopped writing: liveness is `/livez` and `/readyz`, the instance lock and `lazywf_source_silence_seconds`, and `/status` and the gauges answer from memory whatever the table holds ([What to alert on](deployment.md#what-to-alert-on), [Upgrading to 0.5.0](../README.md#upgrading-to-050)) |

`/status` is the same per rule (its `rules` map), plus what the table does not hold; with
`LAZYWF_HEALTH_TOKEN` set it answers only to a request whose `Authorization: Bearer <token>` header
matches (constant-time compare, 401 with `WWW-Authenticate: Bearer` otherwise), while `/livez`,
`/readyz` and the index never ask for it:

| field | meaning |
|---|---|
| `confirmed_through` | the live per-rule position a watcher can wait for: every change before it that concerns this rule has been applied and its actions met `expect`. Unlike `position`, it may pass lazywf's own bookkeeping transactions (the status and fence tables); the saved position never does. An unconfirmed flush keeps it at the transaction start, and buffered keys or a frozen rule apply the same floors as to `position`. During the first resume on another server it equals `position` |
| `pending_keys` | the keys in memory that still wait for a flush whose actions met `expect` |
| `firing` | the rule's one lane is busy: a flush or a reset batch |
| `source_lag_seconds` | how far behind the **source** this rule is, on the source's own clock: the source's `UNIX_TIMESTAMP()`, asked on the control connection at each connect and on each 30 s tick that speaks for a position (so never while a transaction is open, and a transaction longer than that refresh reads on the offset taken before it opened), so no difference between this host's clock and the source's enters the number. It reads `0` only when the stream is proven at the source's head — a heartbeat, or the newest change the reader handed over, of any table, no older than one heartbeat period (the dump's `LAZYWF_HEARTBEAT_MS`) on that clock — the reader is connected with nothing half-read, and the rule has applied everything it was handed with nothing of its own left pending (no keys, no lane, no prep, no reset, no rule or trigger error, no freeze, no backoff of its own or its target's). Anything else is the real age: the age of the rule's last applied change on that clock, so a rule a slow target holds back ages here even while the stream is current. One bound on that age: a **settled** rule whose reader cannot prove the head — a transaction standing half-read in the reader, or the round ended — is measured against the newest of three things: its own last applied change, the newest event the reader has read (of any table), and the last heartbeat. That is the age of what the reader has in hand, so a rule is never blamed for bytes the reader was never handed, and the bound can only ever cut the age, never raise it. A rule holding keys of its own keeps its own age whatever the reader is busy with: a fresh heartbeat is not that rule's alibi. The figure is republished on every status tick, inside an open source transaction as well as between them. `lag_ms` keeps its meaning (the local-clock age of the rule's own marks), `stream_lag_ms` is read on the **source's** clock now, and nothing of this field is written to `lazy_wire_fire_status` |
| `select_ms` | the time of the rule's selects in its last flush |
| `events` | the row changes that matched one of the rule's triggers since start (a row matching two triggers counts twice) |
| `actions_ok`, `actions_failed` | the actions sent since start: one action may carry a batch of keys, so they are not key counts |
| `gtid` | instance only, not per rule: the set this instance has consumed, as its saved cursor carries it — the text whole (`uuid:1-5,…`, or `domain-server-seq,…` on MariaDB) when it is short enough to read, and `{"bytes": …, "sources": …, "intervals": …}` when a long-lived writer has fragmented it into thousands of intervals. `null` before the stream has proved anything, and on an install whose status table has no `binlog_cursor` column. Beside it, `position` reads `null` rather than a placeholder while a dump opened by the set on a server this node's saved files do not belong to: the set, not the file names, says where the stream actually started — [Resuming on another server](#resuming-on-another-server) |
| `stream_error` | instance only, not per rule: the error the stream is currently kept through — a binlog dump 1236 whose message says nothing about the requested position (the server's message with the position it failed at), or a binlog event this build cannot decode (the position it sits at and numeric event metadata — event type, table id when known and event size — instead of the decoder's own text; the WARN adds fixed guidance and ends `; deploy a build that can decode this event`; the decoder's full error chain is at DEBUG) — shown while the dump is retried with that position kept, until the stream delivers events again; [Reset steps](#reset-steps) |
| `statement_events_ignored` | instance only, not per rule: the DML that reached this build as a **statement-format** `QUERY` event since the start — an `INSERT` / `REPLACE` / `UPDATE` / `DELETE` logged by a session that set its own `binlog_format` away from `ROW`, so its rows are not in the binlog at all and the rules on that table missed those changes until the target is rebuilt. Nothing is marked and no reset starts: the engine cannot see the rows. One WARN per table per minute names it (`DML logged in statement format: its rows are not in the binlog, the rules on this table missed this change; set the application session to ROW format and reset the affected rules`, with the kind, schema, table and position and never the statement text, which in this format carries the row values) and counts the events folded into it; past 1000 such tables the lines stop and only the count goes on |
| `binlog_incidents` | instance only, not per rule: the INCIDENT events the source wrote to its binlog since the start, when it changed data it could not log, for example a non-transactional statement that outgrew its statement cache or lost events. Each event increments this counter and writes `INCIDENT event in the binlog: the source reports possibly lost changes; check the source error log and request a reset for affected rules` as a WARN with its position and, when there is one, its GTID. The engine ends the transaction group at the INCIDENT as a commit ends it: its GTID joins the consumed set, and keys read before it are applied as usual. lazywf does not reset rules or re-send targets because of an INCIDENT, because the keys of the changes the source could not log are unknown. The WARN and the counter tell the operator to check the source's error log and, if a target must be made whole, request a reset of the affected rule by changing `reset_requested` ([Reset steps](#reset-steps)) |
| `undecodable` | instance only, not per rule: the binlog events this build could not decode since the start, counted at both sites — the refused event a round backs off from (a reader that comes back to the same bytes counts it again each round), and the refused rows of a watched table, which exit the process. Non-zero with the stream's `position` not moving and a non-null `stream_error` is a reader stuck on bytes this build cannot read: it waits for a new build, not for the source; the number standing back at 0 after every restart, next to that ERROR line, is the crash loop itself. The associated ERROR/WARN uses fixed guidance and numeric event metadata (event type, table id when known and event size); the decoder's full error chain is at DEBUG; [Reset steps](#reset-steps) |
| `binlog_filtered_schemas` | instance only, not per rule: the checked schemas the server's binlog filters drop (sorted); [Binlog filters](server-setup.md#binlog-filters) |
| `backpressure` | instance only, not per rule: the reader's budget state as `{"paused": …, "paused_ms": …, "buffered_keys": …, "budget_keys": …}` — `buffered_keys` the keys buffered across all rules (what `lazywf_pending_keys` sums), `budget_keys` the `LAZYWF_PENDING_BUDGET` that governs them (`null` when it is `0`, so a disabled backpressure reads differently from a run that is merely not paused), `paused` whether the reader is standing still by choice and `paused_ms` how long this pause has held (`null` while it runs). A pause is chosen, not a fault: over the budget the reader stops pulling at the next transaction boundary, the flushes keep draining through it, and it resumes on its own at 90 % of the budget; the count can stand one transaction's keys above the budget, because the pause is only ever taken at a boundary. A reader at one `position` with `paused: true` is waiting for its own flushes, not for the source. The four fields are **one snapshot**, taken at the last status publish (`LAZYWF_STATUS_MS`, and the loop takes it whatever the control connection can answer, an open source transaction and a parked fire gate included) and served until the next one, not a live read: the same publish carries `buffered_keys` as it stood when the tick ran, while the pause's WARN line carries the count as it stood at the boundary the pause began at, and a snapshot taken later in the same pause can read `buffered_keys` lower — even `0`, the flushes having drained meanwhile — with `paused` still `true`, because the resume is decided on the loop's turn after the drain. `lazywf_backpressure_paused` flips at the pause and the resume themselves, so for up to one status publish it can lead this object ([the reader's pause](#the-readers-pause), [Prometheus metrics](#prometheus-metrics)) |
| `source_silence_seconds` | instance only, not per rule: the same number as `lazywf_source_silence_seconds` — the seconds since the source last **answered** something (a control statement, the instance-lock ping, a fence step, a key query, a document select, a binlog item the dump delivered, or a liveness probe the query account answered) — to **one decimal**, and measured **when `/status` is read** rather than read out of the stored status row: the rest of this body is the snapshot of the last status publish — one every `LAZYWF_STATUS_MS`, and the loop takes it inside an open source transaction and while the heal path holds the gate parked alike, so a figure that stands is waiting on the loop's own turn, never on a transaction or on the connection — and this age is the one an operator wants at that moment. It is absent until the engine attaches the source, so a node with no engine attached says nothing rather than `0`, and a **target** that stopped answering ages nothing here ([Prometheus metrics](#prometheus-metrics), [timeouts and what a half-open session costs](deployment.md#timeouts-and-what-a-half-open-session-costs)) |

A client that commits and then reads `SHOW BINARY LOG STATUS` (or `SHOW MASTER STATUS`) can receive
an end that includes lazywf's own status write. Compare that end with the rule's
`confirmed_through`, not `position`: if the foreign change ends at `F` and lazywf's status write
ends at `S > F`, a confirmed rule can show `position = F` and `confirmed_through = S`, while an
unconfirmed flush leaves `confirmed_through` at the transaction start. Waiting for `position` to
reach `S` can therefore last until the next foreign change, or forever on an idle source.

The counters are in memory only: they start at 0 at each start and are not written to
`lazy_wire_fire_status`, which keeps only what a restart needs.

The health listener itself (`LAZYWF_HEALTH_ADDR`, `off` to disable) is bound in `main` **before**
the engine opens the binlog dump, so a refused bind costs nothing: no row has been read, marked or
committed. If the address is already in use or not permitted, `lazywf` logs one ERROR naming the
variable, the address and the OS error —
`LAZYWF_HEALTH_ADDR=<addr>: cannot listen: <os error> (the port is in use or not permitted; choose a
free address, or set it to \`off\`)` — and exits with code **1**, the fatal-startup-error code (a
malformed `host:port` is still the configuration's exit **2**). It does **not** retry: a probe
answered by whoever else holds the port is worse than a node that stops, so the refusal is read as
misconfiguration on the user's end. Setting either variable to `off` (or empty) binds nothing at
all — as leaving `LAZYWF_METRICS_ADDR` unset does — and the INFO line naming an endpoint's URL
comes only after a bind that worked. `LAZYWF_METRICS_ADDR` is bound the same way, before the engine
reads anything ([Prometheus metrics](#prometheus-metrics)).

### The reader's pause

There is no separate per-flush key limit: a flush takes the rule's pending keys. The pending
budget (default 1,000,000 keys across the instance's rules, about 68 MB of heap at the text-key
worst case) is what bounds a flush as well as the buffer.

`LAZYWF_PENDING_BUDGET` is the one bound on what the instance buffers. When the keys the rules hold
waiting pass it — the sum of their `pending_keys`, all of it in memory — the binlog reader stops
polling **at the next transaction boundary**, and starts again on its own once the count falls to 90 %
of the budget (hysteresis, so a count that hovers at the budget does not flap the reader). The pause
stops the pull, not the run: due flushes keep starting and draining to their targets, the loop's wake
and flush-completion arms stay armed, and the stream keeps its savepoints (everything the reader holds
between two reads is sequence state, and the events stay where the pause left them — in the server's
binlog — because the engine reconnects only ever from the applied position). The silence timer is
gated the same way, so a pause the engine chose never reads as a dead source — its arm is held for
the whole pause and re-bases when the pause ends — and neither does one large event the link is still
carrying: before it calls the connection dead the watchdog asks the socket whether it received
anything at all. A pause never claims the source's head either, so the lag figures keep aging. What
that gate does not do is stop the **server** keeping its own clock: while the reader is held nobody
takes bytes, so the server's write to the dump blocks, and a pause that outlasts that connection's
`net_write_timeout` (60 s by default on both families) ends the dump thread. The engine then pays for
a pause it chose with a reconnect and a re-read from the boundary — a stream restart in the log, and
nothing new in `backpressure`. `LAZYWF_NET_WRITE_TIMEOUT_MS` is the word the operator gets to say
about that wait: a session value of the **replication** connection alone, sent as whole seconds
rounded up (`ceil(ms/1000)`, never below 1 s) before each dump request, and no statement at all when
unset or `0`. The count can therefore stand one transaction's keys above the budget: the marks of a
half-read transaction reach the buffers only at its commit, so pausing inside one could wait forever
on keys still unread in the reader. One `WARN` per pause names both numbers (`reader paused: the
buffered keys are over the budget, waiting for the flushes to drain`, with `budget` and `buffered` —
the second being the count as it stood at the boundary the pause began at, over the budget by that
one committing transaction and no more) and one `INFO` per resume says how long it held (`reader
resumed: the buffered keys drained below the resume mark`, with `held_ms` and `buffered`); while a
pause stands, `/status` `backpressure` reports those figures as of its **last status publish** and
`lazywf_backpressure_paused` as of the transition itself, so the two can differ for up to one
`LAZYWF_STATUS_MS`, and a `/status` snapshot from partway through a pause can show `buffered_keys`
far below the WARN's count — even `0`, the flushes having drained — with `paused` still `true`, the
resume being decided on the loop's turn after the drain ([Status](#status), [timeouts and what a
half-open session costs](deployment.md#timeouts-and-what-a-half-open-session-costs)). For an operator
this is the difference between a source that has gone quiet and a run applying its own backlog: lag
growing with `paused: true` is the second one, and the slow side is the delivering one — a target
refusing, a lane held, a target in backoff — which `lazywf_pending_keys{rule}` names. Restarting a
paused instance is never the fix: the buffered keys are memory only, so the restart drops them and
the stream replays them ([What to alert on](deployment.md#what-to-alert-on)).

### Resuming on another server

The instance row carries one consumed GTID set — the instance's **one** set, never one per rule or
per target — of the transactions the stream has committed through, merged once per transaction when
the transaction closes and never on the event path. It travels with the position it describes, in
`binlog_cursor`, so a row cannot hold a position without its set or a set without its position. Only
one kind of start asks about it: the one whose saved `server_identity` is not this server's. A start
on the same server, a first start, and a position the binlog no longer has take exactly the path they
took before the set existed.

The verdict comes from this server's own answers, never from a guess. On MySQL and Percona:
`gtid_mode` is `ON` (any other mode reports an empty or partial `gtid_executed`, and an empty set
covers anything, which is the one outcome a resume must never produce); `@@GLOBAL.gtid_executed`
covers the consumed set; and `@@GLOBAL.gtid_purged` holds nothing the instance never consumed — the
clean stop before the server's own 1236 for a purged dump point. On MariaDB:
`@@GLOBAL.gtid_binlog_state` covers the list, **and** it names no `domain-server` pair the set never
named, since such a pair sends the dump hunting for a binlog that begins that domain and it dies
mid-file. A set that names no transaction is refused. Then the rules: every one of them at or above
the instance position, no row missing, no reset still running — the set is the set of that position
only if nothing stood behind it. Any miss rebuilds every rule as it always did, with the reason in
the log line and the rules' `missing:` rows exactly as before.

| line | meaning |
|---|---|
| `resuming by GTID: this server holds every transaction the instance consumed, and no rule is behind the saved position` (INFO, fields `saved`, `this`) | the verdict: no rule is rebuilt, the positions stand, and what was written while the node was down is read rather than skipped |
| `starting from the consumed GTID set` (INFO, field `position`) | the dump was asked for the set and the server chose where to open it |
| `cannot resume by GTID after the server changed (<reason>); every rule loses continuity and runs its reset steps, as before` (WARN, field `schema`) | the fallback: the behaviour this page described before the set existed, with the reason in the parenthesis |

The reasons that parenthesis names are the gates above, said plainly (each is the whole line's
parenthesis, `<set>` and `<pair>` standing for what the server answered):

* `the saved position carries no GTID set, so no other server can be verified against it (GTIDs off
  at the source, or a position saved before lazywf tracked what it consumed)`, `the saved position
  <cursor> is no cursor this source speaks`, and `the saved GTID set "uuid:6-9" names no
  transaction` — nothing to check;
* `gtid_mode is "OFF", so what this server says it has executed means nothing`,
  `this server reports no executed GTIDs at all: nothing here was ever written under a number the
  consumed set could name`, and on MariaDB `this server reports no GTID binlog state
  (gtid_binlog_state empty or unreadable), so a dump here could not be anchored on a set` — the
  server cannot answer;
* `this server has not executed <set>, a transaction the instance consumed`,
  `this server's gtid_binlog_state does not include <set>` — the new server is missing history;
* `this server has purged <set>, which the instance never consumed: its binlog begins after the
  consumed set`, and on MariaDB `this server's gtid_binlog_state names the source id <pair>, which
  the consumed set never named: the dump would anchor on a file and position this server never wrote`
  — the new server's history does not start where the set does;
* `the rules <names> are behind the instance position, so the set is not the set of that position`
  — the set is only the set of a position everything had caught up to;
* and, on an install that could not add the column, `the status table has no ` `` `binlog_cursor` ``
  `column, so this instance keeps no consumed set to verify another server against (the one ERROR at
  startup names the ALTER statement and the ALTER grant it needs)`.

What may be trusted is what the stream proved, four gates deep: a number joins the set only when its
transaction **committed**, so one cut off by a restart is not in it and the dump is asked for it
again; a run that seeds from the server's own `gtid_executed` / `gtid_binlog_state` holds that seed
back until its stream has consumed through the position read with it, so the server's claim is proven
by the stream; a run that starts **above** that point is unproven for its whole life, since nothing
later can say what it never read, and only the next restart resumes by GTID; and an `XA COMMIT` whose
prepared body was never read this run leaves the set not fully known, which no save carries.

A save that cannot describe its position exactly saves no set: the row keeps the last pair a
successful save wrote. That is why **a stop in the middle of a transaction no longer wipes the saved
set**. Such a stop is also the one case where the shutdown's forced write goes further than keeping:
the stream has proved everything through the settled position — a number joins the set only when its
transaction committed, so the half-read one is not in it, and nothing a rule could ever mark stands
between that position and the last transaction the stream read whole — so the write puts the **settled
pair** on the row and the next start resumes past the transactions this run consumed instead of
reading them again. Where something else holds the resume position below that point — a rule still
behind on its keys, an `XA PREPARE` this run read but never saw resolved — the save keeps the last
written pair instead, and only the transactions consumed *after* it go unattested: attesting past a
lagging rule's unflushed keys is the wrong resume this whole path exists to forbid.

Two degradations, both reported rather than fatal. Where the account cannot run the `ALTER` that
adds `binlog_cursor` — the grants
[the setup page documents](server-setup.md#account) include no `ALTER` —
start logs **one** `ERROR` naming the statement in full, the server's own reason, and the fix
(`GRANT ALTER ON \`<schema>\`.* TO the tool's account`, the schema from the server's own
`SELECT DATABASE()`), and the instance then runs the shape it had before the column existed: nothing
is tracked, `/status` shows `gtid: null`, the column is named in no statement, and the only thing
missing is the resume across a moved source. Someone runs the statement, the next start finds the
column on its own, and the resume is there. And a cursor longer than the column holds whole fails its
write with a refusal naming the column rather than being stored truncated: an instance whose
`gtid_executed` has fragmented into tens of thousands of intervals stops advancing there, because a
partial set would disable the very resume it is saved for.

### The control connection

The engine keeps one connection to the server for its own statements: the rule, trigger and
target tables it re-reads, the `lazy_wire_fire_status` writes, the instance lock (`GET_LOCK`,
`IS_USED_LOCK`, `DO RELEASE_LOCK`) and the source's clock question (`SELECT UNIX_TIMESTAMP()`) that
`source_lag_seconds` is measured on. The commit fence a flush rides before it delivers
(`lazy_wire_fire_fence`) is not on that connection — it goes on a pooled one of the main account —
but it is bounded the same way, because a flush that cannot fence is a flush that never returns.

Every one of those statements is awaited under a **10 s** bound during normal operation. At shutdown,
the final save and `DO RELEASE_LOCK` share **one** 10 s bound, so a held connection cannot add separate
save and release bounds to the stop: the lock is the server's own session state and dies with the
socket when the process exits. In normal operation, a statement that does not answer in time is
treated as the transient fault the engine already had for a broken control connection, not as a hang:

* it is logged **once per stall episode** rather than once per tick, and the connection is replaced
  on the heal path (the abandoned statement's answer may still be unread on the socket, so a ping
  that seems to answer proves nothing there);
* the stream loop, which runs this work inline, keeps streaming in the gaps between the bounded
  retries (they repeat every 5 s), so a control connection the server holds open without answering
  costs a slice of each window instead of the node — one statement excepted: the catalog read of a
  watched table's columns, which a round cannot route rows without, ends its round at that event and
  reads the same transaction again once the connection heals, and ten attempts at one position end
  the run (the line it logs is in the table below). `/livez` reads the main loop's own heartbeat and
  never a control round-trip, so it stays green while the stream keeps going and
  `lazywf healthcheck` keeps the container healthy;
* **a timed-out status write marks nothing**: the write is one transaction and a rule's position
  becomes written only after it answers, so the same keys are sent again on the next tick. A stalled
  control plane costs latency and never costs data;
* the connection the fence asks from the pool and every step on it (the GTID wait, the
  consistent-snapshot probe, the fence probe and write) carry that same bound, so a step that never
  answers is the transient failure the rule already retries rather than a job task lost for the
  outage.

Most of this work **speaks for a position**: the status write, the config reads with their fence and
reload, and the source's clock question all wait for the transaction the stream is reading, because
mid-transaction the only position the engine can honestly name belongs to the previous commit, which
may not even be the one that transaction rolls back to. The instance lock's question is the
exception: the stream loop asks it **wherever it stands** — on the same `LAZYWF_STATUS_MS` cadence,
inside an open source transaction included. One such read has no bound of its own (a row with a large
`BLOB`, a whole transaction in one compressed payload, a slow cross-region hop), and the control
session answers nothing of its own while the loop sits in it, so without that tick a session the
server reaped, an endpoint that restarted, or a standby that took the lock would go unnoticed while
flushes kept firing on a lock nothing had confirmed. The turn asks one read-only `IS_USED_LOCK`,
under that same **10 s** bound, and publishes the figures from memory:

* the answered question is one of the round trips `lazywf_source_silence_seconds` ages from, which is
  why one large event arriving over a slow link no longer climbs it while that connection answers;
* an answer naming another session as the holder is the same fatal line the status write reads out of
  it (`lost the instance lock \`<lock>\``, then `fatal: …` and exit 1) — which is what bounds a
  takeover of this kind to one `LAZYWF_STATUS_MS` plus the statement's bound, inside a transaction as
  well as outside one;
* a connection that stalled or died goes to the heal path below, which parks every flush until the
  lock is confirmed again; a failure that is not the stall itself is said at WARN once per attempt,
  naming the error, and the statement that timed out stays silent the way a stalled statement always
  does;
* while the heal path already has the gate parked, no question is asked at all — a connection the
  engine does not trust would answer it wrongly — and only the bounded heal retry runs on its own
  5 s cadence, while the figures keep publishing on theirs all the same.

What that turn publishes is memory only: the gauges and `/status`. A publish asks no SQL and waits
for nothing, so it keeps running while the heal path holds the gate parked — through an outage of the
control plane the gauges and `/status` stay current, and what the loop does per fault shape is
tabulated in [deployment](deployment.md#timeouts-and-what-a-half-open-session-costs). The
`lazy_wire_fire_status` write is the one statement the tick still owes only between transactions,
with the config fence and reload and the clock question.

Once the connection heals, the engine takes the **instance lock** again before it delivers
anything:

* the take waits up to **5 s** for the server to retire the session this node just closed: that
  session owns the lock until the server notices the connection went away, so asking for it in the
  same instant reads as somebody else holding it;
* a refusal is then read, not counted: the server is asked **who** holds the lock
  (`IS_USED_LOCK`). A holder that is not this node's own session is another instance, and the node
  exits with the line it has always logged for that —
  `the instance lock \`<lock>\` was taken by another instance while the control connection was down`;
* an answer that proves nothing is retried before that same exit: no holder at all, this node's own
  session the server is still closing, or a peer that holds the lock under the id this node recorded
  before the server restarted and handed ids out again (which is the one case the answer cannot
  settle). Two of those are waited out and the third is the exit; each has already waited the 5 s
  above, so a peer the server cannot explain delays the exit by a bounded few rounds and cannot
  escape it;
* **no action fires while the lock is unconfirmed**: a due flush parks before its fence, its keys go
  back to the buffer and no position moves — no strike is counted either. A node that is healing
  streams and delivers nothing, and everything it held back arrives once the take succeeds. The gate
  is read at two moments so a fault cannot slip between them: when the flush is spawned (one that
  starts parked does not even ask for its fence) and again at the last instant before its first send,
  after the fence and the `keys_sql` query have answered — and both of those ride the pools, not the
  control connection, so either can answer for a node the control plane has already left behind. The
  window that remains is the one no check can shut: a stall that begins after that read, with the
  action already on its way, lets this flush through, because a check is never atomic with the send.
  Both parks are the same shape and say the line below.

The lines an operator sees, the first once per episode and the last when the wait ends:

| line | meaning |
|---|---|
| `control statement \`…\` did not answer within 10s: treating it as a broken control connection (the connection is replaced on the heal path, and an item that needed the answer ends its round at the boundary rather than reading on)` | one of the statements above hit its bound; the connection is being replaced |
| `the control connection is stalled: firing waits for the heal path to confirm this node still holds the lock` | a flush parked — before its fence, or before its first send: its keys stay in the buffer, nothing is sent, no position moves |
| `the instance lock is still held and the holder is no peer this node knows: streaming without firing until the take succeeds` (fields `denies`, `of`, `holder`, `own`) | a refusal that names no peer is being waited out; the node streams and fires nothing |
| `the instance lock is taken again: deliveries resume` | the take succeeded: the parked keys fire and deliveries go on |
| `catalog lookup for \`<schema>\`.\`<table>\` failed: <error>: the table cannot route until the catalog answers, so its transaction is read again from the boundary` | the read of a watched table's columns, asked on the control connection when its `TABLE_MAP` arrives, failed — a connection that died, a right revoked from the account, a statement that never answered: that table has no route yet, so the round ends at that event, the connection is healed and the same transaction is read again from its start — no row of it is skipped, and no position passes it. This line names the **table**, once per table and error; the loop's own line names the **error and the position** it dials back to (`processing a binlog event: <error>; re-reading from <position>`, one per attempt), and a table the catalog has answered again is a fresh latch: the next outage of it is named again. Ten attempts at one position are the exit ([Deployment](deployment.md#timeouts-and-what-a-half-open-session-costs)) |

### Prometheus metrics

With `LAZYWF_METRICS_ADDR=host:port` set, `GET /metrics` answers on that **own listener**
(separate from the health one) in the Prometheus text exposition format. Opt-in: unset, empty, or
`off` (case-insensitive) means the endpoint does not exist at all — no listener, no counters, no
cost; a malformed `host:port` is a startup error (exit 2). Like the health listener, it is bound in
`main` **before** the engine opens the binlog dump, so a bind the OS refuses — the port in use, or not
permitted — logs one ERROR naming the variable, the address and the OS error,
`LAZYWF_METRICS_ADDR=<addr>: cannot listen: <os error> (the port is in use or not permitted; choose
a free address, or set it to \`off\`)`, and stops the start with exit **1**, with no retry; the
metrics INFO line comes only after a bind that worked ([Status](#status)). The exposition is
rendered by hand and the hot-path state is plain atomics.

| signal | type | labels |
|---|---|---|
| `lazywf_build_info` | gauge (always 1) | `version` |
| `lazywf_binlog_lag_seconds` | gauge | — (the reader's own distance behind the server, in seconds: the same figure as the instance row's `lag_ms` and `/status` `stream_lag_ms` — the age of the newest event the reader has read or of the last heartbeat, whichever is newer, on the **source's** clock, and `0` while the dump is proven caught up. It ages while the dump is down, an outage of an otherwise idle source included, and it is republished on every status tick whatever the control connection can answer — inside an open source transaction and while the heal path holds the gate parked included) |
| `lazywf_statement_events_ignored_total` | counter | — (DML that arrived as a statement-format QUERY event: a session switched its own `binlog_format` away from `ROW`, so its rows are not in the binlog and the rules on its table missed those changes until they are rebuilt. The same source as the `/status` `statement_events_ignored` field; the table belongs to the WARN line, not to a label) |
| `lazywf_binlog_incidents_total` | counter | — (INCIDENT events in the binlog: the source reports that it changed data it could not log. Instance-wide, with no labels, and the same source as the `/status` `binlog_incidents` field; the position and, when there is one, the GTID belong to the WARN line) |
| `lazywf_binlog_undecodable_total` | counter | — (binlog events this build could not decode: the reader keeps coming back to the position one of them sits at until a build that decodes it ships. The same source as the `/status` `undecodable` field; the position, fixed guidance and numeric event metadata stay in the log line, while the decoder's full error chain is at DEBUG) |
| `lazywf_pending_keys` | gauge | `rule` |
| `lazywf_backpressure_paused` | gauge | — (1 while the reader is paused on the pending-key budget `LAZYWF_PENDING_BUDGET`: the buffered keys are over it and the engine waits for its flushes to drain below the resume mark. The when and the numbers are `/status` `backpressure` and the pause's `WARN` line, so the gauge carries no labels. It is written at the two transitions themselves, so it is the fresher of the two surfaces: for up to one status publish (`LAZYWF_STATUS_MS`) it can read paused where `/status` still says running, and the other way round) |
| `lazywf_source_silence_seconds` | gauge | — (the age in seconds of the last **answered** round trip to the **source**: a control statement, the instance-lock ping, a fence step, a key query, a document select, a binlog item the dump delivered, or a liveness probe the query account answered ([timeouts and what a half-open session costs](deployment.md#timeouts-and-what-a-half-open-session-costs)). It is `0` while the source is answering and rises while it is silent — the one surface that says "nothing behind these sockets has answered me for N seconds" when a peer accepts connections and serves nothing, the stream still holding its position, `lazywf_flush_total{outcome="retry"}` growing only at the retry cadence and `/livez` staying green. It ages from the stamp of the last answer when it is scraped, not from the last publish, so it climbs straight through any gap in the figures. It says nothing about the **targets**: a target that stopped answering ages nothing here. The series is left out of the exposition until the engine attaches it, so a process with no engine attached says nothing rather than a reassuring `0`) |
| `lazywf_source_lag_seconds` | gauge | `rule` (how far behind the source the rule is, on the source's own clock; the same source as the `/status` `source_lag_seconds` field, and deliberately **not** `lazywf_binlog_lag_seconds`, which is the reader's own distance. A settled rule the reader cannot prove at the head is bounded by what the reader has in hand — the newer of the newest event it read and the last heartbeat — so a rule is never held to account for bytes the reader was never handed) |
| `lazywf_flush_total` | counter | `rule`, `target`, `outcome` (`success`: expect met, `retry`: transient, kept pending, `refused`: permanent refusal) |
| `lazywf_dropped_keys_total` | counter | `rule`, `target` (keys dropped after the fifth refusal; each drop also logs one WARN on the event target `lazywf::undelivered` with the full key — the rule's rendered key, including a whole row when the template renders one — [Undelivered keys](../README.md#undelivered-keys)) |
| `lazywf_flush_duration_seconds` | histogram | `rule` (the flush's wall time) |

The only label values are names from the loaded config: a rule name, that rule's target names,
the three outcomes, and the crate version. **Counts never carry keys or row data**: no key value,
refusal reason, endpoint URL or error string can become a label value, and no runtime path can
grow the series — the registry is populated only when a rule loads or changes target, and
flushes, retries and drops touch nothing but the pre-resolved atomic handles. `/metrics` is gated
by the same token `/status` is — **one setting, both listeners**: with `LAZYWF_HEALTH_TOKEN` set
it answers only to a request whose `Authorization: Bearer <token>` header matches (constant-time
compare, 401 with `WWW-Authenticate: Bearer` otherwise, the index open either way), and unset it
answers anyone, as it always did. When either listener is configured with a non-loopback address and
neither `LAZYWF_HEALTH_TOKEN` nor `LAZYWF_HEALTH_TOKEN_FILE` supplies a token, startup logs one WARN
per listener in the form
`<var>=<addr> serves <endpoint> without authentication: set LAZYWF_HEALTH_TOKEN (or _FILE) or bind to 127.0.0.1`.
Neither listener has **TLS**: expose them internally.

### Telemetry

Tracing is opt-in and has **one switch**: the standard OpenTelemetry `OTEL_CONFIG_FILE`.
Unset is off, and off is free. A value naming an existing readable regular file turns
tracing on, and that **one file is the whole configuration** — an OpenTelemetry
declarative-configuration file, read by the telemetry module of the `lazyview` dependency (its
own `src/otel.rs` and `src/otel/`, which this tool never edits). Anything the file wants from the
environment it names itself, through its own `${…}` substitution, which is how an operator carries
`service.name` and `service.instance.id` the standard way. There is no `LAZYWF_*`
telemetry setting, and this tool reads no other `OTEL_*` name at all. `lazywf --help`
prints the same rule and names the keys the spans carry.

| `OTEL_CONFIG_FILE` | telemetry | what the log says |
|---|---|---|
| unset, empty, or whitespace only | off | nothing: unset is the documented default, not a mistake |
| the path of an existing readable regular file | on, built from that file | nothing: a start that turns tracing on has nothing to report |
| anything else — a missing path, a directory, a file the account cannot read | off | one `WARN` naming the variable and the path: `OpenTelemetry: OTEL_CONFIG_FILE=<path> cannot be read (<os error>); telemetry stays off`, or `… is not a regular file; telemetry stays off` |

Telemetry must never stop a pipeline, so each of those off answers, and every problem
**inside** a file, is one `WARN` and a normal start — never a failed start, never a panic:
the text is not JSON, the `file_format` is not a `1.x` version, the file asks for
something this build cannot carry. A problem inside a file that was read is reported with
that file's path in front of it (`<path>: the file is not valid JSON: …`), because
`OTEL_CONFIG_FILE` can name any path and the reason alone would not say which file. A typo
in a path costs spans, not the run. `"disabled":
true` at the top of the file is off as well, and says nothing: that one the operator asked
for, in the file they pointed us at.

**What is traced** is the binlog reader: two spans, and nothing else, because the tool
opens no span of its own anywhere.

| span | one of | attributes |
|---|---|---|
| `lazy-wire-fire.binlog.read_batch` | the events read between two flushes | `lazy-wire-fire.source.position` (where the batch opened), `db.system.name` (the source's product: `mysql`, `mariadb`, `percona`) |
| `lazy-wire-fire.binlog.transaction` | one source transaction, a child of the batch it was read in | `lazy-wire-fire.source.position` (where it opened, then, at its end, where replay would restart), `lazy-wire-fire.events`, `lazy-wire-fire.rows`, and `lazy-wire-fire.source.gtid` where the transaction carried one |

A read batch ends when the dump has nothing left to send **and when a flush starts** while
the engine is outside a transaction — so catching up on a backlog closes a batch at every
flush instead of hanging hundreds of transactions under one parent that never ends.
Dropping the reader ends what is open; a heartbeat, or an event carrying nothing the
reader reads, opens no span and joins no count. A span's full name is
`{scope}.{suffix}`: the **suffix** comes with the reader in the `lazyview` dependency, the **scope**
is this tool's own — `lazy-wire-fire` — which `src/engine.rs` hands the module as a parameter of its
`init`, so a lazywf run reports its spans under its own namespace and **nothing exported names the
dependency the reader comes from** (`lazywf --help` states the same). The attribute keys
follow the same rule, which is what an operator greps for: where the OTel semantic conventions
already name the thing, their name goes out **verbatim** — the source's product is `db.system.name`,
so a backend groups this run's flavor with every other instrumented MySQL, MariaDB or Percona process
— and everywhere else the key is `{scope}.{suffix}`, this tool's own scope again. The five keys above
are all a lazywf run exports, and the suite asserts both halves of that: the keys out of the spans
themselves, and the absence of any other name over the whole exported message
(`otel_config_file_exports_the_binlog_spans_of_a_run`). What the two projects share is the *set* of
attributes and their values, not a name in both binaries. An attribute is a name, a count or
a coordinate: **no key value, payload, statement or DSN reaches a span**, and the one way
a span records a failure (`Span::fail`) takes a `&'static str` class name rather than an
error's text, so nothing of the sort can arrive that way either. With telemetry off, each
of these calls is one relaxed atomic load and no allocation, counted by a suite of its own
(`tests/otel_off_free.rs`, which CI runs as its own step with no server and no DSN).

**Traces only, over OTLP/gRPC.** `meter_provider` and `logger_provider` are read, named in
one `WARN` and ignored, and a section outside the model is named once and ignored rather
than refusing the start. Metrics stay where they are: the `GET /metrics` endpoint above is
untouched by any of this. Of the exporters the model names, this build carries `otlp_grpc`
and `console`; a file asking for `otlp_http` (or `"protocol": "http"`) is refused with the
one `WARN` and traces stay off, as are the TLS options `certificate`, `client_key` and
`client_certificate` — terminate TLS at the collector, or export to a local endpoint with
`insecure: true`. The file's `headers` are sent, as gRPC request metadata, and a pair this
transport cannot carry is named once and never with its value. `console` prints each span
on stdout, which is how to see spans with no collector at all. `tracer_provider.sampler`
defaults to `always_on`; `{"trace_id_ratio_based": {"ratio": 0.05}}` and `parent_based`
are read, and a sampler this build does not have costs one `WARN` and the SDK's own
default, not the run.

**Only `batch` runs.** A batch processor hands each finished span to a queue and exports
on its own thread, where a failed export costs one batch. A `simple` one exports on the
thread that **ended** the span — here, the reader's own task — and on a busy rule that is
how a run stops making progress. So the operator's file cannot put a network export on
the hot path: a `simple` section is read, installed as a **batch** processor over the
same exporter with the standard knobs, and the swap is said once, naming the file —
`<path>: simple exports synchronously on the caller's task; batch is used (only the batch
processor is supported)`. What the swap costs is the one thing a batch always costs: a
finished span waits up to the batch schedule delay (5 s, or what `batch.schedule_delay`
says) before it goes out. Every batch knob the file gives, and every one it leaves out (at
the specification's defaults), is passed to the SDK explicitly, so the flat `OTEL_BSP_*`
names change nothing — with one exception the log states once: this SDK build cannot set
`batch.export_timeout`, so that one knob stays the SDK's own door
(`OTEL_BSP_MAX_EXPORT_TIMEOUT`, the specification's 30 s unless the environment says
otherwise).

The shape is the specification's, and the example this repo carries shows it:
`src/tests/testdata/otel-config.example.json` — `file_format` `1.2`, a `resource`
section, `propagator`, and a `tracer_provider` with one batch `otlp_grpc` processor. The file is the
host's own: it is the fixture the `OTEL_CONFIG_FILE` gate test starts with as its "on" case, and what
it documents is what this tool's `OTEL_CONFIG_FILE` accepts.
`${NAME}`, `${env:NAME}` and `${NAME:-default}` substitute there and nowhere else (`$$`
for a literal `$`, an unset name with no default becoming empty); `file_format` is
required and must name a `1.x` model. That example is also how to carry the standard
resource names, as `"attributes_list": "${OTEL_RESOURCE_ATTRIBUTES}"`: the SDK's own
environment detector is deliberately not installed here, so those names reach the resource
only through the file's substitution. `propagator` is validated — `tracecontext` and
`baggage` are the names this build knows, another is skipped with a `WARN`, and
`tracecontext` stays whatever the file says, because the shared-core seam carries a
transaction's parent through it inside the process. No request lazywf makes today carries
a `traceparent`.

**The resource goes out with the spans.** What the file's `resource` section says, what
`attributes_list` brings in, and the defaults installed under them — `service.name`
(`lazy-wire-fire`, unless the file says otherwise), `service.version`, the source's server
identity (`lazy-wire-fire.source.server` — the same rule as a span's keys: the host's own name in
front of the suffix), `telemetry.sdk.*` — reach the exporter and every
request it makes: the wrapper in front of the OTLP exporter forwards the provider's
`set_resource`, which is the only call an OTLP exporter takes its resource from, and the
e2e suite reads the resource back off what a collector was actually given. A dashboard can
therefore group on `service.name`; the tool's own instance name is deliberately **not**
offered to telemetry, so carry `service.instance.id` through the file when several
instances report to one collector.

An unreachable collector is never an incident of its own. Failed exports are counted and
reach the log as at most one `WARN` a minute — `OpenTelemetry export failed: <reason>;
spans are dropped and the pipeline is unaffected (next such WARN in 60s)` — the spans of
the export that failed go with it, no series appears on `/metrics`, and the exit path
gives the last flush **3 s**, so a collector that has gone cannot hold a stop open. The
absence of telemetry is therefore not itself a signal to alert on; the delivery signals in
the table above are.

## Security

Templates are not escaped for you (there is no context the tool could know), so **values from
rows go through the helper of the place they land in**:

| where | write | not |
|---|---|---|
| a JSON string or value | `"_id":{{json key}}`, `{{json doc}}` | `"_id":"{{key}}"`: a key `1"}}…` adds `_bulk` actions |
| a YAML value | `{{yaml doc}}` | `key: {{value}}`: a value `1` reads back a number, a value `k: 2` leaves the line unparseable |
| a path or query | `/items/{{url_encode key}}.json` | `/items/{{key}}.json`: a key `a?x=` writes another object |
| a regex (Varnish tags) | `{{regex_escape this}}` | `{{this}}`: a key `.*` purges everything |
| a Redis argument | `{{redis_quote this}}`, or `ARGV` of a script | splicing keys into a Lua string |
| SQL | `{{sql_quote key}}`, `{{sql_ident name}}`; an action is one statement, a second is refused ([SQL targets](#sql-targets)) | `'{{key}}'`: a key `x'); DROP …` starts a second statement |

What the tool enforces on its own:

* **The main, binlog and query connections are encrypted by default** (0.3.0): unset `LAZYWF_TLS`
  means `required` for each of those connections unless its DSN host is loopback (a loopback
  address, `localhost`, or a `socket=` DSN connects in plaintext); when TLS is unset or empty,
  `LAZYWF_TLS_CA` implies `verify-full`; an explicit `LAZYWF_TLS=disabled` to a non-loopback
  connection still connects and logs one loud WARN per start.
* **A target credential is never a nonempty literal** (0.3.0): the password-, token- and key-bearing
  `vars` fields accept `env://` / `file://` references only, with the plain-HTTP empty-credential
  exception described in [Targets](#targets); a nonempty literal is refused at load.
* **The health endpoints can be token-gated**: with `LAZYWF_HEALTH_TOKEN` set (or
  `LAZYWF_HEALTH_TOKEN_FILE`, the path of a file holding it) `/status` on the health listener and
  `/metrics` on the metrics one answer 401 with `WWW-Authenticate: Bearer` unless the request
  carries `Authorization: Bearer <token>` (compared in constant time); `/livez`, `/readyz`, the two
  index pages and `lazywf healthcheck` never ask for it, and unset or blank leaves both open as
  before. The value is taken literally and the `_FILE` path is a plain path — no `env://` /
  `file://` grammar — and both variables set, or an unreadable or empty token file, refuses startup
  naming the variable and never the value ([Status](#status), [Prometheus
  metrics](#prometheus-metrics)).
* **Keys are one line of text.** A key with a control character (from a key template, `keys_sql`,
  the snapshot or a stray listing) is ignored. For a key template, the WARN and the rule's
  `last_error` use
  `trigger {trigger}: {source} holds control characters and is ignored; use a one-line text key or repair the key template`,
  where `{source}` names the column or key template; they never carry the key value. The
  `keys_sql` and snapshot WARNs name their trigger or rule and give the same remediation. When a
  `keys_sql` lookup is shared by several triggers, its error or warning names every contributor as
  `triggers 3, 5 keys_sql: ...`. A key template is rendered line by line, so a newline in a value
  cannot mark extra keys.
* **Interpolated values hold no control characters**: `{{x}}` turns them into spaces, so data
  never starts a new header, request, NDJSON line or command (`{{{x}}}` opts out, and
  `{{yaml doc}}` is exempt the same way: its line breaks are the document's own structure and
  every control character of the data sits inside an escaped double-quoted scalar, so use it in a
  body only — [Templates](#templates)). A request line or header with a control character is
  refused; a rendered mail refuses, besides that, an unknown or repeated header, a folded line,
  and more recipients than `vars.recipients` ([SMTP targets](#smtp-targets)).
* **A refused key does not stall its rule.** An action the target refuses (4xx, an unmet
  `expect`, a Redis error) is split until the refused keys stand alone; the others go through.
  When the target has several endpoints, a refusal is judged only once every endpoint has
  answered: a transient failure on any endpoint makes the whole action transient, so the refused
  keys collect no strike. A key refused 5 times while others went through is dropped, named in
  `last_error` (short form, key cut at 200 characters), and logged on the event target
  `lazywf::undelivered` with the full key. For a trigger key it is whatever the rule's key template
  renders; `keys_sql`, snapshot and stray keys come from those configured sources. A whole-row
  template puts that row in the key, and the dead-letter `reason` is scrubbed as described above
  ([the log event](../README.md#undelivered-keys)). This is an exception to the general rule that
  a position advances only after its actions met `expect`: the dropped key is given up and the
  rule's position moves on, so one poison key cannot hold a rule forever. When everything is
  refused, nothing is dropped (the template or the
  target is at fault) and the action is retried instead. Transient failures (connection, timeout,
  5xx, 429, Redis `LOADING`/`READONLY`/…) only wait.
* **Bounded parsing**: response bodies, Redis replies and path indexes (`_path`, `a[n]`, at most
  10000) are capped. Partials (`{{> …}}`) are refused.
* **A SQL target action is one statement.** A rendered statement holding a top-level `;`
  followed by more, or an executable comment (`/*! … */`, `/*!NNNNN … */`, `/*M! … */`), is
  refused before it is sent (the error names the statement count or the comment); the server
  enforces it too — MySQL / MariaDB run the statement as a prepared statement, which refuses
  more than one, and PostgreSQL's extended protocol refuses batches. Optimizer hints
  (`/*+ … */`) stay allowed ([SQL targets](#sql-targets)).
* **Secret references are confined**: `env://` cannot name lazywf's own settings (`LAZYWF_*`), and
  `file://` must resolve (symlinks followed) inside `LAZYWF_SECRET_DIRS` (default
  `/run/secrets:/var/run/secrets`). An `endpoints` entry of the four plain http kinds is confined
  the same way and held to the same rule: its value is a whole webhook URL, read on every request
  and shown only as its origin ([secret http endpoints](#secret-http-endpoints)).
* **The webhook signing secret is a reference.** `vars.sign_secret_ref` is confined like any
  other secret reference and a literal is a load error; it is a credential of the kind, so it
  stays out of the template context and is read only where the signature is computed: it never
  reaches a template or a log ([Webhook signing](#webhook-signing)).

What it cannot enforce, so treat the tool's tables as **admin-only**:

* a writer of `lazy_wire_fire_rule` / `_trigger` runs SQL as the account that runs the
  configuration's queries: lazywf's own account when `LAZYWF_QUERY_*` is unset (give it `SELECT`
  only where rules need it), or the query account — for which a SELECT-only one on the source
  tables is recommended ([server setup](server-setup.md#query-account)) — and sends the result
  anywhere a target points;
* a writer of `lazy_wire_fire_target` chooses where requests (with the credentials of that target)
  go, including internal addresses — this is exactly what `LAZYWF_ALLOWED_HOSTS` answers: since
  0.3.0 an unset list denies every host, so a target row reaches only a listed host (or any host
  under the explicit `*`).

Since 0.3.0 `LAZYWF_ALLOWED_HOSTS` is an opt-out, not an opt-in: **unset (or blank) denies every
target host** — each target fails at load with a refusal naming the setting, its rule keeps its
position and its pending keys. Like every `LAZYWF_*` setting it is read at start, and that is the
one list every reload applies when it builds targets, so widening it takes a restart, after which
the pending keys are delivered. It pins
the endpoint hosts a target may connect to: a comma-separated list of patterns, each an exact host
name (case-insensitive), a `*.` suffix (the subdomains of the name, not the name itself), an IP
literal, or a CIDR range, with an optional `:port` (an IPv6 pattern with a port in brackets,
`[2001:db8::1]:443`). `*` allows any host — the pre-0.3.0 unset behaviour, the operator's explicit
opt-out (`*:443` is refused as invalid).

Every endpoint's effective host and port — the name lazywf connects to, after a `?endpoint=`
override, the derived AWS and Google service hosts, and the S3 virtual-hosted bucket host (the
bucket name in front of the service host) — must match a pattern. A `kafka` endpoint lists every
broker of its set: the check matches all of them, not only the first, and the one off the list is
the host the error names. Matching is on that name:
nothing is resolved in DNS, so an IP pattern matches IP-literal endpoints only, and `localhost`
never matches `127.0.0.1`. An unmatched endpoint is a target load error that names the host and
the setting; it shows in the rule's `last_error`, and the check runs when a target is loaded —
at start, and on a config reload whose target row changed (an unchanged target keeps its checked
load). Not covered: the AWS and Google credential calls (lazywf does not take them from the
target table) and redirects (the HTTP client does not follow them). At start the log names the
mode: a WARN that an unset list denies every target and each one will fail at load (naming both
the setting and its opt-outs), an INFO for `*` (any host, the operator's explicit opt-out), or an
INFO for an explicit list with its pattern count.

## Examples

**Cache purge by tag, several hosts** (no selects: the keys are the tags):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints) VALUES ('varnish', 'http', 'http://cache1:6081, http://cache2:6081');
INSERT INTO lazy_wire_fire_rule (name, target, batch_max_bytes, template, reset_steps) VALUES ('purge', 'varnish', 7000,
'PURGE / HTTP/1.1
Host: {{endpoint.host}}
X-Tags-Pattern: {{#each keys}}((^|,){{regex_escape this}}(,|$)){{#unless @last}}|{{/unless}}{{/each}}
', '[{"once": true, "template": "PURGE / HTTP/1.1\nX-Tags-Pattern: .*\n"}]');
INSERT INTO lazy_wire_fire_trigger (rule, source_table, `key`) VALUES
 ('purge', 'stock', 'product_{{new.product_id}}'),
 ('purge', 'category_product', 'category_{{new.category_id}}\nproduct_{{new.product_id}}');
```

To check that a purge reached the cache, rely on the target's `expect`, the tool's only check of
the response (by default a 2xx on http): an action counts in the rule's `actions_ok` in
`/status`, and its position passes the change, only when `expect` held on every endpoint. A purge
the cache did not accept shows in `actions_failed` and in `last_error` (transient answers are
retried; refusals are split down to the offending keys).

**Redis**, one command per key:

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, vars)
VALUES ('cache', 'redis', 'redis:6379/1', '{"password": "env://REDIS_PASSWORD", "prefix": "cust:"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template) VALUES ('customer_cache', 'cache', 'key',
 'SELECT id AS _key, name, email, IF(active, NULL, ''delete'') AS _op FROM customers WHERE id IN (:keys)',
 '{{#each docs}}{{#if (eq op "delete")}}DEL {{redis_quote target.vars.prefix key}}{{else}}SET {{redis_quote target.vars.prefix key}} {{redis_quote (json doc)}}{{/if}}{{/each}}');
```

**Redis Streams**, one `XADD` per key — a consumer reads the stream as a feed of changes:

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, vars)
VALUES ('stream', 'redis', 'redis:6379/1', '{"password": "env://REDIS_PASSWORD"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES ('orders_changes', 'stream', 'key',
 'SELECT id AS _key, status, total, NULL AS _op FROM orders WHERE id IN (:keys)',
 '{{#each docs}}XADD orders:changes * key {{redis_quote key}} op {{op}} doc {{redis_quote (json doc)}}{{/each}}', 100);
```

A trigger on `orders` marks `{{new.id}}`; a deleted order reaches the consumer as `op = delete`
(because the select carries `NULL AS _op`). Each entry has the fields `key`, `op` and `doc`. The
reply to `XADD` is the new entry id, which `expect` would see in `text` (`body` holds it as a JSON
string); here `expect` is empty, which confirms any reply that is not an error.

The delivery contract is latest state per key, at-least-once: the select runs at flush time, so
the last entry for a key is its current state; and a consumer may see an entry twice — when the
reply is lost after the server stored the `XADD`, the key stays pending and is re-sent. Within
one rule, entries for one key come in change order (the rule's single lane); entries for
different keys in the same flush have no defined order.

**JSON objects in S3**, kept in sync (a `PUT` overwrites, a `DELETE` of a missing object succeeds):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, expect, vars) VALUES ('export', 'http.s3', 'status IN (200, 204)',
 '{"bucket": "exports", "region": "eu-west-1", "access_key_ref": "env://AWS_ACCESS_KEY_ID", "secret_key_ref": "env://AWS_SECRET_ACCESS_KEY"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, snapshot_keys_sql, template, reset_steps) VALUES
 ('customers_json', 'export', 'key',
  'SELECT id AS _key, name, email, NULL AS _op FROM customers WHERE id IN (:keys)',
  'SELECT id AS _key FROM customers',
  '{{#each docs}}{{#if (eq op "delete")}}DELETE /customers/{{url_encode key}}.json HTTP/1.1

{{else}}PUT /customers/{{url_encode key}}.json HTTP/1.1
Content-Type: application/json

{{json doc}}{{/if}}{{/each}}',
  '[{"for_each": "snapshot"}]');
```

The `_op` column is what turns a deleted customer into a `DELETE`: a key that no select returns,
while a select has `_op`, is deleted.

**A YAML body over http**, the same customers as a document a receiver parses (plain tables, one
request per key):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints) VALUES ('collector', 'http', 'http://collector:9090');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES
 ('customers_yaml', 'collector', 'key',
  'SELECT id AS _key, name, note, qty FROM customers WHERE id IN (:keys)',
  '{{#each docs}}POST /customers/{{url_encode key}} HTTP/1.1
Content-Type: application/yaml

{{yaml doc}}{{/each}}', 100);
```

Customer `42` with `name = 'Ana'`, a `note` of two lines and `qty = 3` sends this body, its keys
in the select's column order:

```text
name: Ana
note: "left at the door\nring the bell"
qty: 3
```

`note` is one column holding a line break: it goes out double-quoted with `\n`, so the
receiver's parser hands back the same two lines, `qty` comes back the number the column is, and
a `name` of `2026-11-07` would go out quoted too and stay a string rather than becoming a date.
The template writes the `Content-Type` line itself — the tool adds `Content-Length`, `Host` and
`User-Agent` and no content type of its own — and a `{{yaml doc}}` needs no triple stash.

**Messages to an SQS queue**, one entry per key (a consumer applies each message as the key's
latest state):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, expect, vars) VALUES ('queue', 'sqs',
 'aws-sqs://eu-west-1/123456789012/orders',
 'JSON_EXTRACT(body, ''$.MessageId'') IS NOT NULL',
 '{"access_key_ref": "env://ORDERS_AK", "secret_key_ref": "env://ORDERS_SK"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template) VALUES
 ('orders_queue', 'queue', 'batch', 10,
  'SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)',
  'POST / HTTP/1.1
X-Amz-Target: AmazonSQS.SendMessageBatch
Content-Type: application/x-amz-json-1.0

{"QueueUrl": {{json endpoint.url}}, "Entries": [{{#each docs}}{"Id": "{{@index}}", "MessageBody": {{json (json doc)}}}{{#unless @last}}, {{/unless}}{{/each}}]}');
```

A trigger on `customers` marks `{{new.id}}`. Up to 10 keys go out as one `SendMessageBatch`, and
the answer's entries are checked one by one: `expect` runs per entry with the entry's own JSON as
`body` (here it confirms the `MessageId` SQS returns for the message). For a FIFO queue (a queue
name ending in `.fifo`, `aws-sqs://eu-west-1/123456789012/orders.fifo`) the select adds a
`version` column, one value per state you want delivered (`CONCAT(c.id,
'#', c.rev) AS version` here), and the entry carries `"MessageGroupId": {{json key}}` and
`"MessageDeduplicationId": {{json doc.version}}`.

**Records to a Kinesis stream**, one per key (a consumer applies each record as the key's latest
state):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, expect, vars) VALUES ('stream', 'kinesis',
 'aws-kinesis://eu-west-1/customer-changes',
 'JSON_EXTRACT(body, ''$.SequenceNumber'') IS NOT NULL',
 '{"access_key_ref": "env://AWS_ACCESS_KEY_ID", "secret_key_ref": "env://AWS_SECRET_ACCESS_KEY"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms)
 VALUES ('stream', 'stream', 'batch', 500,
  'SELECT c.id AS _key, c.id, c.name, IF(c.active, NULL, ''delete'') AS _op
     FROM customers c WHERE c.id IN (:keys)',
  'POST / HTTP/1.1
X-Amz-Target: Kinesis_20131202.PutRecords
Content-Type: application/x-amz-json-1.1

{"StreamName": {{json endpoint.stream}}, "Records": [{{#each docs}}{"Data": "{{#if (eq op "delete")}}{{base64 ''{"op":"delete"}''}}{{else}}{{base64 (json doc)}}{{/if}}", "PartitionKey": {{json key}}}{{#unless @last}}, {{/unless}}{{/each}}]}',
  100);
```

A trigger on `customers` marks `{{new.id}}`. Up to 500 keys go out as one `PutRecords`, and the
answer's records are checked one by one: `expect` runs per record with the record's own JSON as
`body` (here it confirms the `SequenceNumber` Kinesis returns for the stored record). `Data` is
the document in base64 (the `base64` helper); a deleted key's record carries `{"op":"delete"}`,
and the reader keys on `PartitionKey`. The endpoint names the stream and the region
(`aws-kinesis://[<region>/]<stream-name>`); without a region in it, one must come from the AWS
default settings. An emulator or a VPC endpoint is given with `?endpoint=`, e.g.
`aws-kinesis://eu-west-1/customer-changes?endpoint=http://kinesis-mock:4568`.

**Messages to an AMQP broker**, one publish per key (a consumer keeps the newest message per
key):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, vars) VALUES ('bus', 'amqp',
 'amqp://broker:5672/', '{"username": "lwf", "password": "env://BUS_PASSWORD"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms)
 VALUES ('orders', 'bus', 'key',
  'SELECT id AS _key, sku, qty, NULL AS _op FROM orders WHERE id IN (:keys)',
  '{{#each docs}}PUBLISH /orders/order.changed
Message-Id: {{key}}

{"key":{{json key}},"op":{{json op}},"doc":{{json doc}}}{{/each}}',
  100);
```

A trigger on `orders` marks `{{new.id}}`. Each changed key is one message: exchange `orders`,
routing key `order.changed`, `Message-Id` the key, and the envelope `{"key","op","doc"}` as the
JSON body. A deleted row arrives with `"op": "delete"`, an upsert with `null`. The broker's
confirm decides: `expect` is empty, so an ack confirms the key; a `basic.return` (312, no queue
is bound to the routing key) refuses the key on its own; a nack is retried with backoff. The
consumer binds a durable queue to the `orders` exchange with the routing key `order.changed`.

**Invoking a Lambda function**, one invocation per key (the function applies each payload as the
key's latest state):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, vars) VALUES
 ('order-sync', 'lambda', 'aws-lambda://eu-west-1/order-sync:live',
  '{"access_key_ref": "env://AWS_ACCESS_KEY_ID", "secret_key_ref": "env://AWS_SECRET_ACCESS_KEY"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, selects, template, debounce_ms) VALUES
 ('orders', 'order-sync', 'key',
  'SELECT c.id AS _key, c.id, c.name FROM customers c WHERE c.id IN (:keys)',
  '{"orders": [{{#each docs}}{"key": {{json key}}, "doc": {{json doc}}}{{#unless @last}}, {{/unless}}{{/each}}]}',
  100);
```

A trigger on `customers` marks `{{new.id}}`. The template is the Invoke payload only (here: the
key and its document); the tool writes and signs the request, so the function is invoked for
each key on the qualifier `live`. With `fire_per = batch` one invocation carries the whole batch
(up to the 6 MB payload limit; 1 MB for `?invocation=event`). `expect` judges the result (here
`JSON_EXTRACT(body, '$.id') IS NOT NULL`); in a batch, the result's `batchItemFailures` lists
the keys that retry, and the others are met. An event invocation is met on its 202 (no
`expect`): the function must be idempotent.

**Messages to a Pub/Sub topic**, one publish per batch (a subscriber keeps the newest message
per key):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, vars) VALUES
 ('orders-topic', 'pubsub', 'gc-pubsub://lwf-test/orders', '{"ordering": true}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, selects, template, debounce_ms)
 VALUES ('orders', 'orders-topic', 'batch', 1000,
  'SELECT c.id AS _key, c.id, c.name, NULL AS _op FROM customers c WHERE c.id IN (:keys)',
  'POST /v1/projects/{{endpoint.project}}/topics/{{endpoint.topic}}:publish HTTP/1.1
Content-Type: application/json

{"messages": [{{#each docs}}{"data": {{json (base64 (json doc))}}, "attributes": {"key": {{json key}}, "op": {{json op}}}{{#if @root.target.vars.ordering}}, "orderingKey": {{json key}}{{/if}}}{{#unless @last}}, {{/unless}}{{/each}}]}',
  100);
```

A trigger on `customers` marks `{{new.id}}`. One publish carries up to 1000 messages: `data` is
the document's JSON in base64, `attributes` the `key` and the `op` (a hard-deleted row arrives
with `"op": "delete"`, the select's `_op` column making keys no select returns deletions), and
`orderingKey` the key, rendered by the conditional when `vars.ordering` is true, so a subscriber
with message ordering on receives each key's messages in publish order. For the emulator,
`?endpoint=` in the endpoint names its address (with no `credentials_ref`, no credentials are
sent).

**Messages to an Azure Service Bus queue**, one batch per flush (a reader keeps the newest
message per key):

```sql
INSERT INTO lazy_wire_fire_target (name, kind, endpoints, expect, vars) VALUES
 ('orders-sb', 'servicebus', 'sb://lwf-test-ns.servicebus.windows.net/orders',
  'JSON_EXTRACT(body, ''$.entity'') IS NOT NULL',
  '{"key_name": "send-rule", "key": "env://SB_SEND_KEY"}');
INSERT INTO lazy_wire_fire_rule (name, target, fire_per, batch_max_keys, batch_max_bytes, selects, template, debounce_ms)
 VALUES ('orders', 'orders-sb', 'batch', 500, 200000,
  'SELECT c.id AS _key, c.id, c.name, NULL AS _op FROM customers c WHERE c.id IN (:keys)',
  'POST / HTTP/1.1
Content-Type: application/json

{"messages": [{{#each docs}}{"value": {{json doc}}}{{#unless @last}}, {{/unless}}{{/each}}]}',
  100);
```

A trigger on `customers` marks `{{new.id}}`: one batch per flush, message *i* the document of key
*i*, and the disposition awaited for that transfer is its answer — `expect` sees
`{"entity": …, "message_id": …}` per message. `vars.key_name` names the shared access rule that
holds the Send right and `vars.key` is its key, a reference only; `vars.session` says the entity
takes sessions (every message then renders its `session`), `vars.dedup` puts a content id on the
wire for the entity's duplicate detection, and `vars.max_message_size` raises the 256 KiB default
to the entity's own limit — which is also the ceiling `batch_max_bytes` must stay under.

**Search index re-sync in place** (OpenSearch / Elasticsearch): upsert everything, then delete
what the index has and the database does not.

```json
[
  {"for_each": "snapshot"},
  {"for_each": "stray",
   "list_template": "POST /{{vars.alias}}/_search HTTP/1.1\nContent-Type: application/json\n\n{\"size\":1000,\"_source\":false,\"sort\":[{\"_id\":\"asc\"}]{{#if reset.next}},\"search_after\":{{json reset.next}}{{/if}}}",
   "keys": "JSON_EXTRACT(body, '$.hits.hits[*]._id')", "next": "JSON_EXTRACT(body, '$.hits.hits[last].sort')"}
]
```

The stray step has no `template`, so the rule's own `_bulk` template renders the deletes (every
`docs` entry has op `delete`).

The index itself must exist: create it and its mapping before the first action — lazywf does not
create it, and a search engine that auto-creates indexes would otherwise do so with a dynamic
mapping. When a target refuses actions instead (auto-creation off), the rule's position holds,
the keys are retried after backoff, and the error is in `last_error`.

## Notes

* Set `binlog_row_metadata=FULL` (MySQL 8.0+, MariaDB 10.5+) to name row images exactly while a DDL is in flight;
  otherwise names come from `information_schema` and a column-count mismatch resets the rules of
  that table.
* A DDL that changes values without row events (`ALTER TABLE … ADD COLUMN … DEFAULT …` read by a
  select) is not detected: request a reset
  (`UPDATE lazy_wire_fire_rule SET reset_requested = NOW(6) WHERE name = …`).
* Tables replaced by a swap (`RENAME TABLE new TO watched`) reset the rules watching them, since
  their rows changed without row events; avoid watching tables that are rebuilt this way often.
  The exception is an online schema change (gh-ost, pt-online-schema-change): when the table
  swapped in was created `LIKE` the watched one while lazywf was streaming, and the same `RENAME`
  moves the watched one away, it holds the same rows (filled through row events), so the rules
  keep their continuity. If you rebuild a table with other rows that way, set
  `SET reset_requested = NOW(6)`. After a lazywf restart during the copy, the swap resets as before.
