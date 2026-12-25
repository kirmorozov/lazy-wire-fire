use super::*;
use crate::targets::eventbridge::{EventBridgeUrl, EVENTBRIDGE_MAX_BYTES, EVENTBRIDGE_MAX_ENTRIES};
use crate::targets::kinesis::KinesisUrl;
use crate::targets::sqs::SqsUrl;

fn sqs(url: &str) -> Result<SqsUrl> {
    SqsUrl::parse(url)
}

fn kin(url: &str) -> Result<KinesisUrl> {
    KinesisUrl::parse(url)
}

fn assert_refusal<T>(result: Result<T>, url: &str, expected: &str) {
    let e = match result {
        Ok(_) => panic!("accepted {url}"),
        Err(e) => e,
    };
    let message = format!("{e:#}");
    assert!(message.contains(expected), "{url}: {message}");
}

#[test]
fn sqs_url_forms() {
    let u = sqs("aws-sqs://123456789012/orders").unwrap();
    assert_eq!(u.region, None);
    assert_eq!(
        (u.account.as_str(), u.queue.as_str()),
        ("123456789012", "orders")
    );
    assert_eq!(u.endpoint, None);
    assert!(!u.fifo());
    let u = sqs("aws-sqs://eu-west-1/123456789012/orders.fifo").unwrap();
    assert_eq!(u.region.as_deref(), Some("eu-west-1"));
    assert!(u.fifo());
    // the emulator's override, raw and percent-encoded
    let u = sqs("aws-sqs://us-east-1/000000000000/q?endpoint=http://127.0.0.1:34561").unwrap();
    assert_eq!(u.endpoint.as_deref(), Some("http://127.0.0.1:34561"));
    let u =
        sqs("aws-sqs://us-east-1/000000000000/q?endpoint=http%3A%2F%2F127.0.0.1%3A34561").unwrap();
    assert_eq!(u.endpoint.as_deref(), Some("http://127.0.0.1:34561"));
    // a VPC endpoint is https, with a trailing slash allowed
    assert!(sqs("aws-sqs://eu-west-1/123456789012/q?endpoint=https://vpce.example:443/").is_ok());
}

#[test]
fn sqs_refuses_bad_urls() {
    for (url, expected) in [
        // the scheme: aws-sqs:// only
        (
            "https://sqs.eu-west-1.amazonaws.com/123456789012/orders",
            "not a plain http(s) URL",
        ),
        ("aws-kinesis://eu-west-1/orders", "not `aws-kinesis://`"),
        ("sqs://123456789012/orders", "kind sqs takes `aws-sqs://`"),
        // the path: two or three segments, no empty ones
        (
            "aws-sqs://orders",
            "kind sqs takes `aws-sqs://<account-id>/<queue-name>`",
        ),
        (
            "aws-sqs://eu-west-1/123456789012/a/b",
            "kind sqs takes `aws-sqs://<account-id>/<queue-name>`",
        ),
        (
            "aws-sqs://123456789012/orders/",
            "path has an empty segment",
        ),
        ("aws-sqs://", "path has an empty segment"),
        // the account and the region
        (
            "aws-sqs://12345678901/orders",
            "account id is twelve digits",
        ),
        (
            "aws-sqs://eu-west-1/12345678901a/orders",
            "account id is twelve digits",
        ),
        (
            "aws-sqs://EU-WEST-1/123456789012/orders",
            "not an AWS region name",
        ),
        (
            "aws-sqs://arn:aws:sqs:eu-west-1/123456789012/orders",
            "not an AWS region name",
        ),
        // the queue name
        ("aws-sqs://123456789012/.fifo", "queue name is 1 to 80"),
        ("aws-sqs://123456789012/a.b", "queue name is 1 to 80"),
        (
            "aws-sqs://123456789012/x.fifo.fifo",
            "queue name is 1 to 80",
        ),
        // userinfo, in the path or in the override
        (
            "aws-sqs://u:p@123456789012/orders",
            "credentials belong in the target's vars",
        ),
        (
            "aws-sqs://123456789012/orders?endpoint=http://u:p@127.0.0.1:34561",
            "credentials belong in the target's vars",
        ),
        // the query: `endpoint` only, once, http(s), no path
        (
            "aws-sqs://123456789012/orders?region=eu-west-1",
            "unknown query parameter `region`",
        ),
        (
            "aws-sqs://123456789012/orders?endpoint=ftp://127.0.0.1:21",
            "only http:// and https:// are supported",
        ),
        (
            "aws-sqs://123456789012/orders?endpoint=http://127.0.0.1:34561/path",
            "without a path",
        ),
        (
            "aws-sqs://123456789012/orders?endpoint=http://a:1&endpoint=http://b:2",
            "`endpoint` is given twice",
        ),
    ] {
        assert_refusal(sqs(url), url, expected);
    }
}

#[test]
fn kinesis_url_forms() {
    let u = kin("aws-kinesis://orders").unwrap();
    assert_eq!((u.region, u.stream.as_str()), (None, "orders"));
    let u = kin("aws-kinesis://eu-west-1/orders.v2_a-b").unwrap();
    assert_eq!(u.region.as_deref(), Some("eu-west-1"));
    assert_eq!(u.stream, "orders.v2_a-b");
    let u = kin("aws-kinesis://orders?endpoint=http://127.0.0.1:34562").unwrap();
    assert_eq!(u.endpoint.as_deref(), Some("http://127.0.0.1:34562"));
}

#[test]
fn kinesis_refuses_bad_urls() {
    for (url, expected) in [
        (
            "https://kinesis.eu-west-1.amazonaws.com",
            "not a plain http(s) URL",
        ),
        ("aws-sqs://123456789012/orders", "not `aws-sqs://`"),
        ("aws-kinesis://", "path has an empty segment"),
        (
            "aws-kinesis://eu-west-1/a/b",
            "kind kinesis takes `aws-kinesis://<stream-name>`",
        ),
        ("aws-kinesis://orders/", "path has an empty segment"),
        (
            "aws-kinesis://eu-west-1/bad name",
            "stream name is 1 to 128",
        ),
        (
            "aws-kinesis://u:p@orders",
            "credentials belong in the target's vars",
        ),
        (
            "aws-kinesis://orders?endpoint=https://k.example/x",
            "without a path",
        ),
        (
            "aws-kinesis://orders?stream=x",
            "unknown query parameter `stream`",
        ),
        // an ARN does not fit the URL form (its slash and colons split the path)
        (
            "aws-kinesis://arn:aws:kinesis:eu-west-1:123456789012:stream/orders",
            "not an AWS region name",
        ),
    ] {
        assert_refusal(kin(url), url, expected);
    }
}

#[test]
fn scheme_errors_name_the_scheme() {
    let e = sqs("https://sqs.eu-west-1.amazonaws.com/123456789012/q").unwrap_err();
    assert!(
        format!("{e:#}").contains("not a plain http(s) URL"),
        "{e:#}"
    );
    let e = kin("aws-sqs://123456789012/q").unwrap_err();
    assert!(format!("{e:#}").contains("not `aws-sqs://`"), "{e:#}");
    let e = eb("https://example.com/bus").unwrap_err();
    assert!(format!("{e:#}").contains("aws-eventbridge://"), "{e:#}");
}

fn eb(url: &str) -> Result<EventBridgeUrl> {
    EventBridgeUrl::parse(url)
}

#[test]
fn eventbridge_url_forms() {
    let u = eb("aws-eventbridge://orders").unwrap();
    assert_eq!((u.region, u.bus.as_str()), (None, "orders"));
    assert_eq!(u.endpoint, None);
    let u = eb("aws-eventbridge://eu-west-1/orders.v2_a-b").unwrap();
    assert_eq!(u.region.as_deref(), Some("eu-west-1"));
    assert_eq!(u.bus, "orders.v2_a-b");
    let u = eb("aws-eventbridge://orders?endpoint=http://127.0.0.1:34569").unwrap();
    assert_eq!(u.endpoint.as_deref(), Some("http://127.0.0.1:34569"));
    // the ARN: its region is the region, the bus is the resource name
    let u = eb("aws-eventbridge://arn:aws:events:eu-west-1:123456789012:event-bus/orders").unwrap();
    assert_eq!(u.region.as_deref(), Some("eu-west-1"));
    assert_eq!(u.bus, "orders");
    let u = eb("aws-eventbridge://arn:aws-cn:events:cn-north-1:123456789012:event-bus/default")
        .unwrap();
    assert_eq!(u.region.as_deref(), Some("cn-north-1"));
    assert_eq!(u.bus, "default");
}

#[test]
fn eventbridge_refuses_bad_urls() {
    for (url, expected) in [
        (
            "https://events.eu-west-1.amazonaws.com",
            "not a plain http(s) URL",
        ),
        ("aws-sqs://123456789012/orders", "not `aws-sqs://`"),
        (
            "eventbridge://orders",
            "kind eventbridge takes `aws-eventbridge://`",
        ),
        ("aws-eventbridge://", "path has an empty segment"),
        ("aws-eventbridge://orders/", "path has an empty segment"),
        (
            "aws-eventbridge://eu-west-1/bad name",
            "event bus name is 1 to 256",
        ),
        (
            "aws-eventbridge://eu-west-1/a/b",
            "event bus name is 1 to 256",
        ),
        (
            "aws-eventbridge://u:p@orders",
            "credentials belong in the target's vars",
        ),
        (
            "aws-eventbridge://orders?endpoint=ftp://127.0.0.1:21",
            "only http:// and https:// are supported",
        ),
        (
            "aws-eventbridge://orders?region=eu-west-1",
            "unknown query parameter `region`",
        ),
        (
            "aws-eventbridge://eu-west-1/orders?endpoint=http://127.0.0.1:34569/x",
            "without a path",
        ),
        // not region/bus (the first segment is no region, the second no ARN)
        ("aws-eventbridge://Orders/orders", "not an AWS region name"),
        // the ARN: seven parts, events, event-bus, twelve-digit account, valid region and name
        (
            "aws-eventbridge://arn:aws:events:eu-west-1:123456789012:event-bus",
            "an event bus ARN is",
        ),
        (
            "aws-eventbridge://arn:aws:events:eu-west-1:123456789012:rule/orders",
            "an event bus ARN is",
        ),
        (
            "aws-eventbridge://arn:aws:sqs:eu-west-1:123456789012:event-bus/orders",
            "an event bus ARN is",
        ),
        (
            "aws-eventbridge://arn:aws:events:eu-west-1:12345678901:event-bus/orders",
            "account id is twelve digits",
        ),
        (
            "aws-eventbridge://arn:aws:events:eu-west-1:123456789012:event-bus/bad*name",
            "event bus name is 1 to 256",
        ),
        // the ARN carries its region, so a region segment before it is a mistake
        (
            "aws-eventbridge://eu-west-1/arn:aws:events:eu-west-1:123456789012:event-bus/orders",
            "names its own region",
        ),
    ] {
        assert_refusal(eb(url), url, expected);
    }
    // 256 characters are the longest name
    assert!(eb(&format!("aws-eventbridge://{}", "b".repeat(256))).is_ok());
    let long = format!("aws-eventbridge://{}", "b".repeat(257));
    assert_refusal(eb(&long), &long, "event bus name is 1 to 256");
}

#[test]
fn eventbridge_limits_are_the_documented_ones() {
    assert_eq!(EVENTBRIDGE_MAX_ENTRIES, 10);
    assert_eq!(EVENTBRIDGE_MAX_BYTES, 1_048_576);
}

#[test]
fn region_comes_from_the_url_then_the_environment_then_the_profile() {
    let env = |vars: &'static [(&'static str, &'static str)]| {
        move |n: &str| {
            vars.iter()
                .find(|(k, _)| *k == n)
                .map(|(_, v)| v.to_string())
        }
    };
    let config = || Some("ap-south-1".to_string());
    // the URL wins
    assert_eq!(
        region_from(
            Some("eu-west-1"),
            env(&[("AWS_REGION", "us-east-1")]),
            config
        )
        .as_deref(),
        Some("eu-west-1")
    );
    // AWS_REGION, then AWS_DEFAULT_REGION
    assert_eq!(
        region_from(
            None,
            env(&[("AWS_REGION", "us-east-1"), ("AWS_DEFAULT_REGION", "x-y-1")]),
            config
        )
        .as_deref(),
        Some("us-east-1")
    );
    assert_eq!(
        region_from(None, env(&[("AWS_DEFAULT_REGION", "us-west-2")]), config).as_deref(),
        Some("us-west-2")
    );
    // the shared config profile, only when the environment has none
    assert_eq!(
        region_from(None, env(&[]), config).as_deref(),
        Some("ap-south-1")
    );
    // none of them: no region
    assert_eq!(region_from(None, env(&[]), || None), None);
}

#[test]
fn config_region_reads_the_named_profile() {
    let text = "# shared config\n[default]\nregion = us-east-2\n\n[profile work]\noutput = json\nregion=eu-central-1\n";
    assert_eq!(config_region(text, "default").as_deref(), Some("us-east-2"));
    assert_eq!(config_region(text, "work").as_deref(), Some("eu-central-1"));
    assert_eq!(config_region(text, "missing"), None);
    // a `region` under another profile is not this one's
    assert_eq!(
        config_region(
            "[profile a]\nregion = x-y-1\n[default]\noutput=json\n",
            "default"
        ),
        None
    );
}

#[test]
fn percent_decode_walks_bytes_and_stays_lenient() {
    // The shapes from the audit (report §3): the two `PANIC` rows must now
    // return the escape kept as it is, the rest byte for byte as before.
    assert_eq!(percent_decode("a%20b"), "a b");
    assert_eq!(percent_decode("x%"), "x%");
    assert_eq!(percent_decode("%zz"), "%zz");
    // `%` then a three-byte character: `&s[1..3]` ends inside the `€` and
    // used to panic; the pair is not two hex digits, so it stays.
    assert_eq!(percent_decode("%\u{20AC}x"), "%\u{20AC}x");
    // `%` then two two-byte characters: the slice was on boundaries but is
    // no hex, so it stayed before and stays now.
    assert_eq!(percent_decode("%\u{00E9}\u{00E9}"), "%\u{00E9}\u{00E9}");
    assert_eq!(percent_decode("+a+b"), " a b");
    // the audit's rendered form body, and the same character at the very end
    assert_eq!(percent_decode("100%\u{20AC}"), "100%\u{20AC}");
    // a real escape is still a real escape, even one whose bytes spell a character
    assert_eq!(percent_decode("%E2%82%AC"), "\u{20AC}");
    // in a path, `+` is a literal plus (`%2B` is still an escape)
    assert_eq!(percent_decode_path("a+b"), "a+b");
    assert_eq!(percent_decode_path("%2B"), "+");
}

#[test]
fn canonical_target_re_encodes_a_raw_percent_before_a_character() {
    // `?k=%<euro>&a=1` is what a template renders when a record holds a raw
    // `%` before a character: the decode keeps it, the re-encode escapes the
    // `%` itself, and the query is sorted like every other canonical target.
    assert_eq!(
        canonical_target("?k=%\u{20AC}&a=1"),
        ("/".to_string(), "a=1&k=%25%E2%82%AC".to_string())
    );
    // unchanged next to it: a well-formed pair round-trips as before
    assert_eq!(
        canonical_target("/q?k=a%20b"),
        ("/q".to_string(), "k=a%20b".to_string())
    );
}
