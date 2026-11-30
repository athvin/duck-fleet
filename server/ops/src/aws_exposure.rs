//! Check the external DNS and TLS path to the deployed Ingress before sending credentials.
use std::{collections::BTreeSet, io::Read, net::SocketAddr, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Url, redirect::Policy, tls::TlsInfo};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use tokio::time::{Instant, sleep, timeout};

async fn addresses(host: &str) -> Result<BTreeSet<SocketAddr>> {
    Ok(tokio::net::lookup_host((host, 443)).await?.collect())
}

fn check_addresses(public: &BTreeSet<SocketAddr>, origin: &BTreeSet<SocketAddr>) -> Result<()> {
    ensure!(
        !public.is_empty() && public.is_subset(origin),
        "public DNS returned {public:?}, while the Ingress ALB returned {origin:?}. Set the record to DNS only and point it to the Ingress ALB."
    );
    Ok(())
}

async fn check_public_listener(
    builder: reqwest::ClientBuilder,
    url: &Url,
    address: SocketAddr,
    leaf: &[u8],
) -> Result<()> {
    let host = url.host_str().context("missing exposure host")?;
    let client = builder
        .no_proxy()
        .https_only(true)
        .redirect(Policy::none())
        .timeout(Duration::from_secs(5))
        .resolve(host, address)
        .tls_info(true)
        .build()?;
    let response = client.head(url.clone()).send().await.with_context(|| {
        format!("TLS request to {host} at {address} failed. Check the ACM certificate and set the record to DNS only.")
    })?;
    let peer = response
        .extensions()
        .get::<TlsInfo>()
        .and_then(TlsInfo::peer_certificate);
    ensure!(
        peer == Some(leaf),
        "{host} at {address} presented a different leaf certificate. Set the record to DNS only and check the ALB's ACM certificate."
    );
    ensure!(
        response.status() == reqwest::StatusCode::OK
            && response
                .headers()
                .get("x-duckfleet-listener")
                .and_then(|v| v.to_str().ok())
                == Some("public"),
        "{host} at {address} did not return healthy public-listener status. Verify the Ingress routes to the gateway public listener on port 8081."
    );
    Ok(())
}

async fn probe(url: &Url, alb: &str, leaf: &[u8]) -> Result<()> {
    let host = url.host_str().context("missing exposure host")?;
    let (public, origin) = tokio::try_join!(addresses(host), addresses(alb))?;
    check_addresses(&public, &origin)?;
    for address in public {
        check_public_listener(Client::builder(), url, address, leaf).await?;
    }
    Ok(())
}

pub async fn run(args: Vec<String>) -> Result<()> {
    let [host, alb] = args.as_slice() else {
        bail!(
            "usage: aws-verify-exposure <public host> <ingress ALB hostname>, with the configured ACM leaf PEM on stdin"
        );
    };
    let url = Url::parse(&format!("https://{host}/healthz"))?;
    ensure!(
        url.host_str() == Some(host.as_str()),
        "invalid exposure hostname"
    );
    let mut pem = Vec::new();
    std::io::stdin().take(32_769).read_to_end(&mut pem)?;
    ensure!(pem.len() <= 32_768, "unexpected ACM certificate size");
    let leaf = CertificateDer::from_pem_slice(&pem).context("invalid ACM leaf certificate")?;
    // The two DNS lookups can straddle load balancer address changes.
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let result = timeout(Duration::from_secs(20), probe(&url, alb, &leaf))
            .await
            .context("DNS or TLS probe timed out")
            .and_then(|r| r);
        match result {
            Ok(()) => {
                println!(
                    "Verified {host} resolves to {alb}, serves the configured ACM certificate and reaches the healthy public gateway listener"
                );
                return Ok(());
            }
            Err(error) if Instant::now() >= deadline => return Err(error),
            Err(_) => sleep(Duration::from_secs(4)).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_every_public_address() {
        let origin = "192.0.2.1:443".parse().unwrap();
        let proxy = "192.0.2.2:443".parse().unwrap();
        let alb = BTreeSet::from([origin]);
        assert!(check_addresses(&alb, &alb).is_ok());
        for public in [
            BTreeSet::new(),
            BTreeSet::from([proxy]),
            BTreeSet::from([origin, proxy]),
        ] {
            assert!(
                check_addresses(&public, &alb)
                    .unwrap_err()
                    .to_string()
                    .contains("DNS only")
            );
        }
    }

    #[tokio::test]
    async fn verifies_the_leaf_and_public_listener_with_the_public_host_as_sni() -> Result<()> {
        use rustls::{ServerConfig, ServerConnection, StreamOwned, pki_types::PrivateKeyDer};
        use std::{
            fs,
            io::{BufRead, BufReader, Write},
            net::TcpListener,
            process::Command,
            sync::Arc,
        };

        let _ = rustls::crypto::ring::default_provider().install_default();
        let dir = tempfile::tempdir()?;
        let path = |name: &str| dir.path().join(name);
        let openssl = |args: &[&str]| -> Result<()> {
            let output = Command::new("openssl")
                .args(args)
                .current_dir(dir.path())
                .output()?;
            ensure!(
                output.status.success(),
                "openssl fixture: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            Ok(())
        };
        openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=Exposure Test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
        ])?;
        openssl(&[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=demo.test",
            "-keyout",
            "leaf.key",
            "-out",
            "leaf.csr",
        ])?;
        fs::write(
            path("extensions"),
            "subjectAltName=DNS:demo.test\nextendedKeyUsage=serverAuth\n",
        )?;
        openssl(&[
            "x509",
            "-req",
            "-in",
            "leaf.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "extensions",
            "-out",
            "leaf.pem",
        ])?;
        let leaf = CertificateDer::from_pem_file(path("leaf.pem"))?;
        let ca = reqwest::Certificate::from_pem(&fs::read(path("ca.pem"))?)?;
        let tls = Arc::new(
            ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(
                    vec![leaf.clone()],
                    PrivateKeyDer::from_pem_file(path("leaf.key"))?,
                )?,
        );
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let server = std::thread::spawn(move || -> Result<()> {
            for (status, marker) in [
                ("200 OK", "X-DuckFleet-Listener: public\r\n"),
                ("200 OK", "X-DuckFleet-Listener: public\r\n"),
                ("200 OK", ""),
                (
                    "503 Service Unavailable",
                    "X-DuckFleet-Listener: public\r\n",
                ),
            ] {
                let (stream, _) = listener.accept()?;
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                let mut stream = StreamOwned::new(ServerConnection::new(tls.clone())?, stream);
                let mut request = BufReader::new(&mut stream);
                let mut line = String::new();
                while request.read_line(&mut line)? != 0 && line != "\r\n" {
                    line.clear();
                }
                ensure!(stream.conn.server_name() == Some("demo.test"));
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\n{marker}Content-Length: 0\r\nConnection: close\r\n\r\n"
                )?;
                stream.flush()?;
            }
            Ok(())
        });
        let url = Url::parse(&format!("https://demo.test:{}/healthz", address.port()))?;
        let client = || Client::builder().tls_certs_merge([ca.clone()]);
        check_public_listener(client(), &url, address, &leaf).await?;
        let wrong = check_public_listener(client(), &url, address, b"different leaf")
            .await
            .unwrap_err();
        assert!(wrong.to_string().contains("different leaf certificate"));
        for _ in 0..2 {
            let wrong_listener = check_public_listener(client(), &url, address, &leaf)
                .await
                .unwrap_err();
            assert!(
                wrong_listener
                    .to_string()
                    .contains("healthy public-listener")
            );
        }
        server.join().expect("local TLS server panicked")?;
        Ok(())
    }
}
