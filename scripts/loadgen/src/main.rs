use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::Instant;

struct WorkerResult {
    latencies_us: Vec<u64>,
    statuses: BTreeMap<String, u64>,
    upstreams: BTreeMap<String, u64>,
    errors: Vec<String>,
}

fn parse_url(url: &str) -> Result<(String, u16, String), String> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| "only http:// URLs are supported".to_string())?;
    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().map_err(|e| e.to_string())?),
        None => (host_port.to_string(), 80),
    };
    Ok((host, port, path.to_string()))
}

async fn read_http_response<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> Result<(u16, Option<String>, bool), String> {
    let mut status_line = String::new();
    let n = reader
        .read_line(&mut status_line)
        .await
        .map_err(|e| e.to_string())?;
    if n == 0 {
        return Err("EOF on status line".to_string());
    }
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("bad status line: {status_line}"))?
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    let mut should_close = false;
    let mut upstream_node: Option<String> = None;

    loop {
        let mut line = String::new();
        let bytes = reader
            .read_line(&mut line)
            .await
            .map_err(|e| e.to_string())?;
        if bytes == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.trim_end_matches(['\r', '\n']).split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "content-length" => {
                    content_length = val.parse::<usize>().ok();
                }
                "transfer-encoding" if val.to_ascii_lowercase().contains("chunked") => {
                    chunked = true;
                }
                "connection" if val.eq_ignore_ascii_case("close") => {
                    should_close = true;
                }
                "x-upstream-node" => {
                    upstream_node = Some(val.to_string());
                }
                _ => {}
            }
        }
    }

    if chunked {
        loop {
            let mut size_line = String::new();
            reader
                .read_line(&mut size_line)
                .await
                .map_err(|e| e.to_string())?;
            let hex = size_line.split(';').next().unwrap_or("").trim();
            let chunk_len = usize::from_str_radix(hex, 16).map_err(|e| e.to_string())?;
            if chunk_len == 0 {
                loop {
                    let mut trailer = String::new();
                    let bytes = reader
                        .read_line(&mut trailer)
                        .await
                        .map_err(|e| e.to_string())?;
                    if bytes == 0 || trailer == "\r\n" || trailer == "\n" {
                        break;
                    }
                }
                break;
            }
            let mut buf = vec![0u8; chunk_len + 2];
            reader
                .read_exact(&mut buf)
                .await
                .map_err(|e| e.to_string())?;
        }
    } else if let Some(len) = content_length {
        if len > 0 {
            let mut buf = vec![0u8; len];
            reader
                .read_exact(&mut buf)
                .await
                .map_err(|e| e.to_string())?;
        }
    } else {
        should_close = true;
    }

    Ok((status, upstream_node, should_close))
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (sorted.len() - 1) as f64 * (p / 100.0);
    let lo = idx.floor() as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    let frac = idx - lo as f64;
    let us = sorted[lo] as f64 * (1.0 - frac) + sorted[hi] as f64 * frac;
    (us / 1000.0 * 1000.0).round() / 1000.0
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!("Usage: loadgen <url> <requests> <concurrency>");
        std::process::exit(2);
    }

    let url = &args[1];
    let total_requests: usize = args[2].parse().expect("invalid requests");
    let concurrency: usize = args[3].parse().expect("invalid concurrency");

    let (host, port, path) = parse_url(url).expect("invalid url");
    let addr = format!("{host}:{port}");
    let raw_req = Arc::new(
        format!(
            "GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: keep-alive\r\nUser-Agent: acsa-loadgen/1.0\r\n\r\n"
        )
        .into_bytes(),
    );

    let counter = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let addr = addr.clone();
        let req = raw_req.clone();
        let counter = counter.clone();

        handles.push(tokio::spawn(async move {
            let mut res = WorkerResult {
                latencies_us: Vec::new(),
                statuses: BTreeMap::new(),
                upstreams: BTreeMap::new(),
                errors: Vec::new(),
            };
            let mut conn: Option<BufReader<TcpStream>> = None;

            loop {
                let idx = counter.fetch_add(1, Ordering::Relaxed);
                if idx >= total_requests {
                    break;
                }

                let t0 = Instant::now();
                let mut attempt_ok = false;
                for retry in 0..2 {
                    if conn.is_none() {
                        match TcpStream::connect(&addr).await {
                            Ok(stream) => {
                                let _ = stream.set_nodelay(true);
                                conn = Some(BufReader::new(stream));
                            }
                            Err(err) => {
                                if retry == 1 {
                                    *res.statuses.entry("error".to_string()).or_insert(0) += 1;
                                    if res.errors.len() < 5 {
                                        res.errors.push(err.to_string());
                                    }
                                }
                                continue;
                            }
                        }
                    }

                    let reader = conn.as_mut().unwrap();
                    if let Err(err) = reader.get_mut().write_all(&req).await {
                        conn = None;
                        if retry == 1 {
                            *res.statuses.entry("error".to_string()).or_insert(0) += 1;
                            if res.errors.len() < 5 {
                                res.errors.push(err.to_string());
                            }
                        }
                        continue;
                    }

                    match read_http_response(reader).await {
                        Ok((status, upstream, should_close)) => {
                            let elapsed_us = t0.elapsed().as_micros() as u64;
                            res.latencies_us.push(elapsed_us);
                            *res.statuses.entry(status.to_string()).or_insert(0) += 1;
                            if let Some(up) = upstream {
                                *res.upstreams.entry(up).or_insert(0) += 1;
                            }
                            if should_close {
                                conn = None;
                            }
                            attempt_ok = true;
                            break;
                        }
                        Err(err) => {
                            conn = None;
                            if retry == 1 && !attempt_ok {
                                *res.statuses.entry("error".to_string()).or_insert(0) += 1;
                                if res.errors.len() < 5 {
                                    res.errors.push(err);
                                }
                            }
                        }
                    }
                }
            }
            res
        }));
    }

    let mut all_latencies: Vec<u64> = Vec::with_capacity(total_requests);
    let mut statuses: BTreeMap<String, u64> = BTreeMap::new();
    let mut upstreams: BTreeMap<String, u64> = BTreeMap::new();
    let mut errors: Vec<String> = Vec::new();

    for h in handles {
        let w = h.await.unwrap();
        all_latencies.extend(w.latencies_us);
        for (k, v) in w.statuses {
            *statuses.entry(k).or_insert(0) += v;
        }
        for (k, v) in w.upstreams {
            *upstreams.entry(k).or_insert(0) += v;
        }
        for e in w.errors {
            if errors.len() < 10 {
                errors.push(e);
            }
        }
    }

    let duration_secs = started.elapsed().as_secs_f64();
    all_latencies.sort_unstable();
    let rps = if duration_secs > 0.0 {
        total_requests as f64 / duration_secs
    } else {
        0.0
    };
    let avg_ms = if all_latencies.is_empty() {
        0.0
    } else {
        let sum: u128 = all_latencies.iter().map(|&v| v as u128).sum();
        ((sum as f64 / all_latencies.len() as f64) / 1000.0 * 1000.0).round() / 1000.0
    };
    let min_ms = all_latencies
        .first()
        .map(|&v| (v as f64 / 1000.0 * 1000.0).round() / 1000.0)
        .unwrap_or(0.0);
    let max_ms = all_latencies
        .last()
        .map(|&v| (v as f64 / 1000.0 * 1000.0).round() / 1000.0)
        .unwrap_or(0.0);

    let out = json!({
        "url": url,
        "requests": total_requests,
        "concurrency": concurrency,
        "duration_secs": (duration_secs * 10000.0).round() / 10000.0,
        "rps": (rps * 100.0).round() / 100.0,
        "latency_ms": {
            "min": min_ms,
            "avg": avg_ms,
            "p50": percentile(&all_latencies, 50.0),
            "p95": percentile(&all_latencies, 95.0),
            "p99": percentile(&all_latencies, 99.0),
            "max": max_ms,
        },
        "status_codes": statuses,
        "upstream_nodes": upstreams,
        "errors": errors,
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}
