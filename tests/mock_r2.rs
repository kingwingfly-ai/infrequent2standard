use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use infrequent2standard::config::{R2Config, build_s3_client};
use infrequent2standard::pipeline::{
    NoopProgress, RunOptions, format_bytes, run_migration, verify_all_standard,
};
use infrequent2standard::s3::{
    CancelSignal, ConvertOptions, MAX_SINGLE_COPY_SIZE, MIN_PART_SIZE, compute_part_ranges,
    encode_copy_source, is_retryable_error_code, is_retryable_status, noop_log,
};

#[test]
fn test_encode_copy_source() {
    assert_eq!(
        encode_copy_source("my-bucket", "images/2026/a.jpg"),
        "my-bucket/images/2026/a.jpg"
    );
    assert_eq!(
        encode_copy_source("my-bucket", "folder/photo #1 (50%)+test?a=1&b=2.jpg"),
        "my-bucket/folder/photo%20%231%20%2850%25%29%2Btest%3Fa%3D1%26b%3D2.jpg"
    );
    assert_eq!(
        encode_copy_source("my-bucket", "dir/unreserved-_.~file.mp4"),
        "my-bucket/dir/unreserved-_.~file.mp4"
    );
    assert_eq!(
        encode_copy_source("my-bucket", "/leading/slash.png"),
        "my-bucket//leading/slash.png"
    );
    assert_eq!(
        encode_copy_source("my-bucket", "photos/假期.jpg"),
        "my-bucket/photos/%E5%81%87%E6%9C%9F.jpg"
    );
}

#[test]
fn test_compute_part_ranges_exact_and_remainder() {
    let exact = compute_part_ranges(10 * 1024 * 1024, MIN_PART_SIZE).unwrap();
    assert_eq!(exact.len(), 2);
    assert_eq!(exact[0].part_number, 1);
    assert_eq!(exact[0].start, 0);
    assert_eq!(exact[0].end_inclusive, 5 * 1024 * 1024 - 1);
    assert_eq!(exact[1].part_number, 2);
    assert_eq!(exact[1].start, 5 * 1024 * 1024);
    assert_eq!(exact[1].end_inclusive, 10 * 1024 * 1024 - 1);

    let five_gib_plus_one = MAX_SINGLE_COPY_SIZE + 1;
    let parts = compute_part_ranges(five_gib_plus_one, 256 * 1024 * 1024).unwrap();
    assert_eq!(parts.len(), 21);
    for p in &parts[..20] {
        assert_eq!(p.len(), 256 * 1024 * 1024);
    }
    assert_eq!(parts[20].len(), 1);
    assert_eq!(parts[0].start, 0);
    assert_eq!(parts.last().unwrap().end_inclusive, five_gib_plus_one - 1);
    for w in parts.windows(2) {
        assert_eq!(w[0].end_inclusive + 1, w[1].start);
        assert_eq!(w[0].part_number + 1, w[1].part_number);
    }
}

#[test]
fn test_compute_part_ranges_auto_scales_for_terabyte_object() {
    let four_tib = 4u64 * 1024 * 1024 * 1024 * 1024;
    let parts = compute_part_ranges(four_tib, 256 * 1024 * 1024).unwrap();
    assert!(parts.len() <= 10_000);
    assert_eq!(parts[0].start, 0);
    assert_eq!(parts.last().unwrap().end_inclusive, four_tib - 1);
    let first_len = parts[0].len();
    for p in &parts[..parts.len() - 1] {
        assert_eq!(p.len(), first_len);
    }
    assert!(parts.last().unwrap().len() <= first_len);
}

#[test]
fn test_compute_part_ranges_rejects_invalid() {
    assert!(compute_part_ranges(0, MIN_PART_SIZE).is_err());
    assert!(compute_part_ranges(10 * 1024 * 1024, MIN_PART_SIZE - 1).is_err());
    assert!(compute_part_ranges(10 * 1024 * 1024, MAX_SINGLE_COPY_SIZE + 1).is_err());
}

#[test]
fn test_r2_config_validation() {
    let valid = R2Config::from_lookup(|k| match k {
        "R2_ENDPOINT" => Some(" https://abc.r2.cloudflarestorage.com/ ".into()),
        "R2_BUCKET" => Some(" media-prod ".into()),
        "R2_KEY_ID" => Some("key123".into()),
        "R2_SECRET_KEY" => Some("sec456".into()),
        _ => None,
    })
    .unwrap();
    assert_eq!(valid.endpoint, "https://abc.r2.cloudflarestorage.com");
    assert_eq!(valid.bucket, "media-prod");

    // Missing var
    assert!(R2Config::from_lookup(|_| None).is_err());
    // Invalid scheme
    assert!(
        R2Config::from_lookup(|k| match k {
            "R2_ENDPOINT" => Some("abc.r2.cloudflarestorage.com".into()),
            "R2_BUCKET" => Some("b".into()),
            "R2_KEY_ID" => Some("k".into()),
            "R2_SECRET_KEY" => Some("s".into()),
            _ => None,
        })
        .is_err()
    );
    // Bucket with slash
    assert!(
        R2Config::from_lookup(|k| match k {
            "R2_ENDPOINT" => Some("https://abc.r2.cloudflarestorage.com".into()),
            "R2_BUCKET" => Some("b/sub".into()),
            "R2_KEY_ID" => Some("k".into()),
            "R2_SECRET_KEY" => Some("s".into()),
            _ => None,
        })
        .is_err()
    );
}

#[test]
fn test_retry_predicates_and_format_bytes() {
    assert!(is_retryable_status(408));
    assert!(is_retryable_status(429));
    assert!(is_retryable_status(500));
    assert!(is_retryable_status(503));
    assert!(!is_retryable_status(400));
    assert!(!is_retryable_status(403));
    assert!(!is_retryable_status(404));
    assert!(!is_retryable_status(501));

    assert!(is_retryable_error_code("SlowDown"));
    assert!(is_retryable_error_code("ServiceUnavailable"));
    assert!(!is_retryable_error_code("AccessDenied"));

    assert_eq!(format_bytes(512), "512 B");
    assert_eq!(format_bytes(1024), "1.00 KiB");
    assert_eq!(format_bytes(5 * 1024 * 1024), "5.00 MiB");
    assert_eq!(format_bytes(5 * 1024 * 1024 * 1024), "5.00 GiB");
}

// ============================================================================
// In-process Mock Cloudflare R2 S3 Server for full end-to-end pipeline testing
// ============================================================================

#[derive(Debug, Clone)]
struct MockObject {
    size: u64,
    storage_class: String,
    etag: String,
    content_type: Option<String>,
    cache_control: Option<String>,
    content_disposition: Option<String>,
    content_encoding: Option<String>,
    content_language: Option<String>,
    metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
struct MockMultipart {
    key: String,
    storage_class: String,
    content_type: Option<String>,
    cache_control: Option<String>,
    content_disposition: Option<String>,
    content_encoding: Option<String>,
    content_language: Option<String>,
    metadata: BTreeMap<String, String>,
    parts: BTreeMap<i32, (String, u64)>, // part_number -> (etag, len)
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    query: String,
    headers: HashMap<String, String>,
}

struct MockR2State {
    bucket: String,
    page_size: usize,
    objects: BTreeMap<String, MockObject>,
    multiparts: HashMap<String, MockMultipart>,
    aborted_uploads: Vec<String>,
    requests: Vec<RecordedRequest>,
    next_upload_id: usize,
    /// Optional fault injection: fail the first N single CopyObject calls with 503.
    fail_copy_object_503_remaining: usize,
    /// Optional fault injection: fail UploadPartCopy for part_number == 2 with 503 N times.
    fail_part2_503_remaining: usize,
    /// Optional fault injection: always fail UploadPartCopy for part_number == 2 with 403.
    fail_part2_403_always: bool,
    /// Optional fault injection: stall CopyObject for this long to test instant cancellation.
    stall_copy_object: Option<Duration>,
}

impl MockR2State {
    fn new(bucket: &str, page_size: usize) -> Self {
        Self {
            bucket: bucket.to_string(),
            page_size,
            objects: BTreeMap::new(),
            multiparts: HashMap::new(),
            aborted_uploads: Vec::new(),
            requests: Vec::new(),
            next_upload_id: 1,
            fail_copy_object_503_remaining: 0,
            fail_part2_503_remaining: 0,
            fail_part2_403_always: false,
            stall_copy_object: None,
        }
    }
}

async fn start_mock_r2(state: Arc<Mutex<MockR2State>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                loop {
                    let Some(req) = read_http_request(&mut socket).await else {
                        break;
                    };
                    let resp = handle_s3_request(&state, req).await;
                    if socket.write_all(&resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    format!("http://{addr}")
}

struct ParsedHttpRequest {
    method: String,
    path: String,
    query: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

async fn read_http_request(socket: &mut tokio::net::TcpStream) -> Option<ParsedHttpRequest> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let header_str = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut lines = header_str.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?;
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target.to_string(), String::new()),
    };

    let mut headers = HashMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let mut body = buf[header_end..].to_vec();
    while body.len() < content_len {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);

    Some(ParsedHttpRequest {
        method,
        path,
        query,
        headers,
        body,
    })
}

fn percent_decode_str(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

fn parse_query_params(query: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if query.is_empty() {
        return map;
    }
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(percent_decode_str(k), percent_decode_str(v));
        } else {
            map.insert(percent_decode_str(pair), String::new());
        }
    }
    map
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn http_response(status: u16, reason: &str, headers: &[(&str, String)], body: &str) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
        body.len()
    );
    for (k, v) in headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out.into_bytes()
}

fn error_xml(code: &str, message: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message></Error>"
    )
}

async fn handle_s3_request(state: &Arc<Mutex<MockR2State>>, req: ParsedHttpRequest) -> Vec<u8> {
    let mut st = state.lock().await;
    st.requests.push(RecordedRequest {
        method: req.method.clone(),
        path: req.path.clone(),
        query: req.query.clone(),
        headers: req.headers.clone(),
    });

    // Reject unsupported R2 headers to prove our client never sends them!
    if req.headers.contains_key("x-amz-tagging-directive")
        || req.headers.contains_key("x-amz-copy-source-if-match")
    {
        return http_response(
            501,
            "Not Implemented",
            &[("Content-Type", "application/xml".into())],
            &error_xml("NotImplemented", "Unsupported R2 header sent"),
        );
    }

    let bucket_prefix = format!("/{}", st.bucket);
    let qparams = parse_query_params(&req.query);

    // 1. ListObjectsV2: GET /<bucket>?list-type=2...
    if req.method == "GET" && (req.path == bucket_prefix || req.path == format!("{bucket_prefix}/"))
    {
        let prefix = qparams.get("prefix").cloned().unwrap_or_default();
        let start_idx: usize = qparams
            .get("continuation-token")
            .and_then(|t| t.parse().ok())
            .unwrap_or(0);

        let matching: Vec<(&String, &MockObject)> = st
            .objects
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .collect();

        let end_idx = (start_idx + st.page_size).min(matching.len());
        let is_truncated = end_idx < matching.len();

        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        xml.push_str(&format!("<Name>{}</Name>", xml_escape(&st.bucket)));
        xml.push_str(&format!("<IsTruncated>{is_truncated}</IsTruncated>"));
        if is_truncated {
            xml.push_str(&format!(
                "<NextContinuationToken>{end_idx}</NextContinuationToken>"
            ));
        }
        for (key, obj) in &matching[start_idx..end_idx] {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag><StorageClass>{}</StorageClass></Contents>",
                xml_escape(key),
                obj.size,
                xml_escape(&obj.etag),
                xml_escape(&obj.storage_class),
            ));
        }
        xml.push_str("</ListBucketResult>");

        return http_response(
            200,
            "OK",
            &[("Content-Type", "application/xml".into())],
            &xml,
        );
    }

    // Extract object key from path `/<bucket>/<percent-encoded-key>`
    let Some(raw_key) = req.path.strip_prefix(&format!("{bucket_prefix}/")) else {
        return http_response(
            404,
            "Not Found",
            &[("Content-Type", "application/xml".into())],
            &error_xml("NoSuchBucket", "Bucket not found"),
        );
    };
    let key = percent_decode_str(raw_key);

    // 2. HeadObject: HEAD /<bucket>/<key>
    if req.method == "HEAD" {
        let Some(obj) = st.objects.get(&key) else {
            return http_response(404, "Not Found", &[], "");
        };
        let mut hdrs = vec![
            ("Content-Length", obj.size.to_string()),
            ("ETag", obj.etag.clone()),
            ("x-amz-storage-class", obj.storage_class.clone()),
        ];
        if let Some(v) = &obj.content_type {
            hdrs.push(("Content-Type", v.clone()));
        }
        if let Some(v) = &obj.cache_control {
            hdrs.push(("Cache-Control", v.clone()));
        }
        if let Some(v) = &obj.content_disposition {
            hdrs.push(("Content-Disposition", v.clone()));
        }
        if let Some(v) = &obj.content_encoding {
            hdrs.push(("Content-Encoding", v.clone()));
        }
        if let Some(v) = &obj.content_language {
            hdrs.push(("Content-Language", v.clone()));
        }
        let meta_headers: Vec<(String, String)> = obj
            .metadata
            .iter()
            .map(|(k, v)| (format!("x-amz-meta-{k}"), v.clone()))
            .collect();

        // HEAD response must have empty body while keeping real Content-Length header!
        let mut out = String::from("HTTP/1.1 200 OK\r\nConnection: keep-alive\r\n");
        for (k, v) in hdrs {
            out.push_str(&format!("{k}: {v}\r\n"));
        }
        for (k, v) in meta_headers {
            out.push_str(&format!("{k}: {v}\r\n"));
        }
        out.push_str("\r\n");
        return out.into_bytes();
    }

    // 3. CreateMultipartUpload: POST /<bucket>/<key>?uploads
    if req.method == "POST" && qparams.contains_key("uploads") {
        let upload_id = format!("upload-{}", st.next_upload_id);
        st.next_upload_id += 1;

        let mut metadata = BTreeMap::new();
        for (k, v) in &req.headers {
            if let Some(meta_k) = k.strip_prefix("x-amz-meta-") {
                metadata.insert(meta_k.to_string(), v.clone());
            }
        }

        let storage_class = req
            .headers
            .get("x-amz-storage-class")
            .cloned()
            .unwrap_or_else(|| "STANDARD".into());

        st.multiparts.insert(
            upload_id.clone(),
            MockMultipart {
                key: key.clone(),
                storage_class,
                content_type: req.headers.get("content-type").cloned(),
                cache_control: req.headers.get("cache-control").cloned(),
                content_disposition: req.headers.get("content-disposition").cloned(),
                content_encoding: req.headers.get("content-encoding").cloned(),
                content_language: req.headers.get("content-language").cloned(),
                metadata,
                parts: BTreeMap::new(),
            },
        );

        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
            xml_escape(&st.bucket),
            xml_escape(&key),
            xml_escape(&upload_id),
        );
        return http_response(
            200,
            "OK",
            &[("Content-Type", "application/xml".into())],
            &xml,
        );
    }

    // 4. CompleteMultipartUpload: POST /<bucket>/<key>?uploadId=...
    if req.method == "POST" && qparams.contains_key("uploadId") {
        let upload_id = qparams.get("uploadId").cloned().unwrap_or_default();
        let Some(mp) = st.multiparts.remove(&upload_id) else {
            return http_response(
                404,
                "Not Found",
                &[("Content-Type", "application/xml".into())],
                &error_xml("NoSuchUpload", "Upload not found"),
            );
        };
        assert_eq!(mp.key, key);

        // Verify submitted part numbers in XML body are strictly sorted ascending!
        let body_str = String::from_utf8_lossy(&req.body);
        let mut submitted_parts = Vec::new();
        for chunk in body_str.split("<PartNumber>").skip(1) {
            if let Some((num_s, _)) = chunk.split_once("</PartNumber>") {
                submitted_parts.push(num_s.trim().parse::<i32>().unwrap());
            }
        }
        let mut sorted = submitted_parts.clone();
        sorted.sort();
        assert_eq!(
            submitted_parts, sorted,
            "CompleteMultipartUpload parts must be sorted"
        );
        assert_eq!(submitted_parts.len(), mp.parts.len());

        let total_size: u64 = mp.parts.values().map(|(_, len)| *len).sum();
        let new_etag = format!("\"mp-{}-{}\"", upload_id, mp.parts.len());

        st.objects.insert(
            key.clone(),
            MockObject {
                size: total_size,
                storage_class: mp.storage_class,
                etag: new_etag.clone(),
                content_type: mp.content_type,
                cache_control: mp.cache_control,
                content_disposition: mp.content_disposition,
                content_encoding: mp.content_encoding,
                content_language: mp.content_language,
                metadata: mp.metadata,
            },
        );

        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
            xml_escape(&st.bucket),
            xml_escape(&key),
            xml_escape(&new_etag),
        );
        return http_response(
            200,
            "OK",
            &[("Content-Type", "application/xml".into())],
            &xml,
        );
    }

    // 5. AbortMultipartUpload: DELETE /<bucket>/<key>?uploadId=...
    if req.method == "DELETE" && qparams.contains_key("uploadId") {
        let upload_id = qparams.get("uploadId").cloned().unwrap_or_default();
        st.multiparts.remove(&upload_id);
        st.aborted_uploads.push(upload_id);
        return http_response(204, "No Content", &[], "");
    }

    // 6. UploadPartCopy: PUT /<bucket>/<key>?partNumber=...&uploadId=...
    if req.method == "PUT" && qparams.contains_key("uploadId") && qparams.contains_key("partNumber")
    {
        let upload_id = qparams.get("uploadId").cloned().unwrap_or_default();
        let part_number: i32 = qparams
            .get("partNumber")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        if part_number == 2 && st.fail_part2_403_always {
            return http_response(
                403,
                "Forbidden",
                &[("Content-Type", "application/xml".into())],
                &error_xml("AccessDenied", "Injected permanent failure on part 2"),
            );
        }
        if part_number == 2 && st.fail_part2_503_remaining > 0 {
            st.fail_part2_503_remaining -= 1;
            return http_response(
                503,
                "Service Unavailable",
                &[("Content-Type", "application/xml".into())],
                &error_xml("SlowDown", "Injected transient error on part 2"),
            );
        }

        let copy_src = req.headers.get("x-amz-copy-source").cloned().unwrap();
        let expected_src = encode_copy_source(&st.bucket, &key);
        assert_eq!(
            copy_src, expected_src,
            "UploadPartCopy x-amz-copy-source mismatch"
        );

        let range = req.headers.get("x-amz-copy-source-range").cloned().unwrap();
        let (start, end) = range
            .strip_prefix("bytes=")
            .and_then(|r| r.split_once('-'))
            .map(|(a, b)| (a.parse::<u64>().unwrap(), b.parse::<u64>().unwrap()))
            .unwrap();
        let src_obj = st.objects.get(&key).unwrap();
        assert!(end < src_obj.size);
        let len = end - start + 1;

        let part_etag = format!("\"part-{part_number}-{start}-{end}\"");
        let mp = st.multiparts.get_mut(&upload_id).unwrap();
        mp.parts.insert(part_number, (part_etag.clone(), len));

        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyPartResult><ETag>{}</ETag></CopyPartResult>",
            xml_escape(&part_etag)
        );
        return http_response(
            200,
            "OK",
            &[("Content-Type", "application/xml".into())],
            &xml,
        );
    }

    // 7. Single CopyObject: PUT /<bucket>/<key> with x-amz-copy-source
    if req.method == "PUT" && req.headers.contains_key("x-amz-copy-source") {
        if let Some(delay) = st.stall_copy_object {
            drop(st);
            tokio::time::sleep(delay).await;
            return http_response(
                504,
                "Gateway Timeout",
                &[("Content-Type", "application/xml".into())],
                &error_xml("RequestTimeout", "Simulated stall finished"),
            );
        }
        if st.fail_copy_object_503_remaining > 0 {
            st.fail_copy_object_503_remaining -= 1;
            return http_response(
                503,
                "Service Unavailable",
                &[("Content-Type", "application/xml".into())],
                &error_xml("ServiceUnavailable", "Injected transient 503"),
            );
        }

        let copy_src = req.headers.get("x-amz-copy-source").cloned().unwrap();
        let expected_src = encode_copy_source(&st.bucket, &key);
        assert_eq!(
            copy_src, expected_src,
            "CopyObject x-amz-copy-source mismatch"
        );
        assert_eq!(
            req.headers.get("x-amz-metadata-directive").map(String::as_str),
            Some("COPY")
        );
        let target_sc = req
            .headers
            .get("x-amz-storage-class")
            .cloned()
            .unwrap_or_else(|| "STANDARD".into());

        let obj = st.objects.get_mut(&key).unwrap();
        obj.storage_class = target_sc;
        let etag = obj.etag.clone();

        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><ETag>{}</ETag></CopyObjectResult>",
            xml_escape(&etag)
        );
        return http_response(
            200,
            "OK",
            &[("Content-Type", "application/xml".into())],
            &xml,
        );
    }

    http_response(
        400,
        "Bad Request",
        &[("Content-Type", "application/xml".into())],
        &error_xml("BadRequest", "Unexpected mock request"),
    )
}

fn make_client(endpoint: &str, bucket: &str) -> aws_sdk_s3::Client {
    let cfg = R2Config {
        endpoint: endpoint.to_string(),
        bucket: bucket.to_string(),
        key_id: "test-key".to_string(),
        secret_key: "test-secret".to_string(),
    };
    build_s3_client(&cfg, Duration::from_secs(30))
}

fn seed_mixed_bucket(state: &mut MockR2State) {
    state.objects.insert(
        "images/already-standard.jpg".into(),
        MockObject {
            size: 120_000,
            storage_class: "STANDARD".into(),
            etag: "\"std1\"".into(),
            content_type: Some("image/jpeg".into()),
            cache_control: None,
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            metadata: BTreeMap::new(),
        },
    );
    state.objects.insert(
        "images/01.png".into(),
        MockObject {
            size: 250_000,
            storage_class: "STANDARD_IA".into(),
            etag: "\"ia1\"".into(),
            content_type: Some("image/png".into()),
            cache_control: Some("public, max-age=86400".into()),
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            metadata: BTreeMap::from([("db-id".into(), "img_1".into())]),
        },
    );
    state.objects.insert(
        "photos/2026/假期 #1 + 50%.jpg".into(),
        MockObject {
            size: 400_000,
            storage_class: "STANDARD_IA".into(),
            etag: "\"ia2\"".into(),
            content_type: Some("image/jpeg".into()),
            cache_control: None,
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            metadata: BTreeMap::new(),
        },
    );
    state.objects.insert(
        "videos/big movie.mp4".into(),
        MockObject {
            size: 12 * 1024 * 1024, // 12 MiB -> 3 parts (5 + 5 + 2 MiB) when threshold = 6 MiB
            storage_class: "STANDARD_IA".into(),
            etag: "\"vid1\"".into(),
            content_type: Some("video/mp4".into()),
            cache_control: Some("public, max-age=31536000".into()),
            content_disposition: Some("inline; filename=\"big movie.mp4\"".into()),
            content_encoding: Some("identity".into()),
            content_language: Some("en-US".into()),
            metadata: BTreeMap::from([
                ("db-id".into(), "vid_42".into()),
                ("owner".into(), "alice".into()),
            ]),
        },
    );
}

#[tokio::test]
async fn test_end_to_end_migration_retries_and_verification() {
    let mut initial = MockR2State::new("media-bucket", 2); // force multi-page ListObjectsV2
    seed_mixed_bucket(&mut initial);
    // Inject transient 503 errors on both single CopyObject and multipart UploadPartCopy!
    initial.fail_copy_object_503_remaining = 2;
    initial.fail_part2_503_remaining = 1;

    let state = Arc::new(Mutex::new(initial));
    let endpoint = start_mock_r2(Arc::clone(&state)).await;
    let client = make_client(&endpoint, "media-bucket");

    let cancel = CancelSignal::new();
    let options = RunOptions {
        prefix: None,
        single_key: None,
        dry_run: false,
        concurrency: 4,
        multipart_concurrency: 2,
        convert: ConvertOptions {
            multipart_threshold: 6 * 1024 * 1024,
            part_size: MIN_PART_SIZE,
            part_concurrency: 2,
            max_retries: 4,
        },
        verbose: false,
    };

    let summary = run_migration(
        &client,
        "media-bucket",
        &options,
        Arc::clone(&cancel),
        Arc::new(NoopProgress),
    )
    .await
    .unwrap();

    assert!(summary.failed.is_empty(), "failed: {:?}", summary.failed);
    assert_eq!(summary.scanned_objects, 4);
    assert_eq!(summary.already_standard_objects, 1);
    assert_eq!(summary.ia_single_objects, 2);
    assert_eq!(summary.ia_multipart_objects, 1);
    assert_eq!(summary.multipart_parts_total, 3);

    // Verification pass must find 0 STANDARD_IA objects remaining.
    let verify = verify_all_standard(&client, "media-bucket", None, None, 3, cancel, noop_log())
        .await
        .unwrap();
    assert_eq!(verify.total_objects, 4);
    assert_eq!(verify.standard_objects, 4);
    assert_eq!(verify.remaining_ia_objects, 0);

    // Inspect server state: exact same 4 keys, ALL STANDARD, ALL metadata preserved, ZERO deletes!
    let st = state.lock().await;
    assert_eq!(st.objects.len(), 4);
    assert!(st.multiparts.is_empty());
    assert!(st.aborted_uploads.is_empty());
    assert!(
        !st.requests.iter().any(|r| r.method == "DELETE"),
        "must never DELETE objects"
    );

    // Already-STANDARD object was never touched by PUT/POST.
    assert!(!st.requests.iter().any(|r| {
        (r.method == "PUT" || r.method == "POST") && r.path.contains("already-standard.jpg")
    }));

    // Verify all single CopyObject requests sent STANDARD + COPY and no unwanted checksum headers.
    let single_copies: Vec<&RecordedRequest> = st
        .requests
        .iter()
        .filter(|r| {
            r.method == "PUT"
                && r.headers.contains_key("x-amz-copy-source")
                && !r.query.contains("uploadId=")
        })
        .collect();
    assert_eq!(
        single_copies.len(),
        4,
        "2 objects + 2 injected 503 retries = 4 single CopyObject requests"
    );
    for req in &single_copies {
        assert_eq!(
            req.headers.get("x-amz-storage-class").map(String::as_str),
            Some("STANDARD")
        );
        assert_eq!(
            req.headers
                .get("x-amz-metadata-directive")
                .map(String::as_str),
            Some("COPY")
        );
        assert!(!req.headers.contains_key("x-amz-checksum-crc32"));
    }

    // Large video kept exact key, exact size, STANDARD class, and ALL metadata!
    let vid = st.objects.get("videos/big movie.mp4").unwrap();
    assert_eq!(vid.storage_class, "STANDARD");
    assert_eq!(vid.size, 12 * 1024 * 1024);
    assert_eq!(vid.content_type.as_deref(), Some("video/mp4"));
    assert_eq!(
        vid.cache_control.as_deref(),
        Some("public, max-age=31536000")
    );
    assert_eq!(
        vid.content_disposition.as_deref(),
        Some("inline; filename=\"big movie.mp4\"")
    );
    assert_eq!(vid.content_encoding.as_deref(), Some("identity"));
    assert_eq!(vid.content_language.as_deref(), Some("en-US"));
    assert_eq!(vid.metadata.get("db-id").map(String::as_str), Some("vid_42"));
    assert_eq!(vid.metadata.get("owner").map(String::as_str), Some("alice"));

    // Special-character Unicode key kept exact key & became STANDARD.
    let special = st.objects.get("photos/2026/假期 #1 + 50%.jpg").unwrap();
    assert_eq!(special.storage_class, "STANDARD");
}

#[tokio::test]
async fn test_dry_run_makes_zero_write_requests() {
    let mut initial = MockR2State::new("media-bucket", 2);
    seed_mixed_bucket(&mut initial);
    let state = Arc::new(Mutex::new(initial));
    let endpoint = start_mock_r2(Arc::clone(&state)).await;
    let client = make_client(&endpoint, "media-bucket");

    let options = RunOptions {
        prefix: None,
        single_key: None,
        dry_run: true,
        concurrency: 4,
        multipart_concurrency: 2,
        convert: ConvertOptions {
            multipart_threshold: 6 * 1024 * 1024,
            part_size: MIN_PART_SIZE,
            part_concurrency: 2,
            max_retries: 2,
        },
        verbose: false,
    };

    let summary = run_migration(
        &client,
        "media-bucket",
        &options,
        CancelSignal::new(),
        Arc::new(NoopProgress),
    )
    .await
    .unwrap();

    assert!(summary.dry_run);
    assert_eq!(summary.scanned_objects, 4);
    assert_eq!(summary.already_standard_objects, 1);
    assert_eq!(summary.ia_single_objects, 2);
    assert_eq!(summary.ia_multipart_objects, 1);
    assert_eq!(summary.multipart_parts_total, 3);
    assert_eq!(summary.estimated_write_class_a_ops, 2 + (3 + 2));

    let st = state.lock().await;
    assert!(
        st.requests.iter().all(|r| r.method == "GET"),
        "dry-run must only send GET ListObjectsV2 requests"
    );
    assert_eq!(
        st.objects.get("videos/big movie.mp4").unwrap().storage_class,
        "STANDARD_IA"
    );
}

#[tokio::test]
async fn test_multipart_permanent_failure_aborts_and_preserves_original() {
    let mut initial = MockR2State::new("media-bucket", 10);
    seed_mixed_bucket(&mut initial);
    initial.fail_part2_403_always = true;

    let state = Arc::new(Mutex::new(initial));
    let endpoint = start_mock_r2(Arc::clone(&state)).await;
    let client = make_client(&endpoint, "media-bucket");

    let options = RunOptions {
        prefix: None,
        single_key: Some("videos/big movie.mp4".into()),
        dry_run: false,
        concurrency: 2,
        multipart_concurrency: 1,
        convert: ConvertOptions {
            multipart_threshold: 6 * 1024 * 1024,
            part_size: MIN_PART_SIZE,
            part_concurrency: 1,
            max_retries: 3,
        },
        verbose: false,
    };

    let summary = run_migration(
        &client,
        "media-bucket",
        &options,
        CancelSignal::new(),
        Arc::new(NoopProgress),
    )
    .await
    .unwrap();

    assert_eq!(summary.failed.len(), 1);
    assert_eq!(summary.failed[0].key, "videos/big movie.mp4");

    let st = state.lock().await;
    // Orphan multipart upload must have been aborted!
    assert!(st.multiparts.is_empty());
    assert_eq!(st.aborted_uploads.len(), 1);

    // 403 is non-retryable: part 2 must only have been attempted ONCE!
    let part2_attempts = st
        .requests
        .iter()
        .filter(|r| r.method == "PUT" && r.query.contains("partNumber=2"))
        .count();
    assert_eq!(part2_attempts, 1, "403 AccessDenied must not be retried");

    // Original object must remain completely untouched at the exact same key!
    let vid = st.objects.get("videos/big movie.mp4").unwrap();
    assert_eq!(vid.storage_class, "STANDARD_IA");
    assert_eq!(vid.etag, "\"vid1\"");
    assert_eq!(vid.size, 12 * 1024 * 1024);

    // Other IA objects untouched because single_key scoped the run.
    assert_eq!(
        st.objects.get("images/01.png").unwrap().storage_class,
        "STANDARD_IA"
    );
}

#[tokio::test]
async fn test_cancel_aborts_hung_request_immediately() {
    let mut initial = MockR2State::new("media-bucket", 10);
    seed_mixed_bucket(&mut initial);
    initial.stall_copy_object = Some(Duration::from_secs(60));

    let state = Arc::new(Mutex::new(initial));
    let endpoint = start_mock_r2(Arc::clone(&state)).await;
    let client = make_client(&endpoint, "media-bucket");

    let cancel = CancelSignal::new();
    let cancel_trigger = Arc::clone(&cancel);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        cancel_trigger.cancel();
    });

    let options = RunOptions {
        prefix: None,
        single_key: Some("images/01.png".into()),
        dry_run: false,
        concurrency: 2,
        multipart_concurrency: 1,
        convert: ConvertOptions {
            multipart_threshold: 6 * 1024 * 1024,
            part_size: MIN_PART_SIZE,
            part_concurrency: 1,
            max_retries: 3,
        },
        verbose: false,
    };

    let started = Instant::now();
    let summary = run_migration(
        &client,
        "media-bucket",
        &options,
        cancel,
        Arc::new(NoopProgress),
    )
    .await
    .unwrap();

    assert!(summary.cancelled);
    assert!(summary.failed.is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "cancellation took too long: {:?}",
        started.elapsed()
    );
}
