fn main() {
    example::main();
}

#[cfg(any(feature = "rustls", feature = "openssl"))]
mod example {
    use std::env;
    use std::process;

    use kafkang::client::{FetchOffset, KafkaClient, SecurityConfig, TlsBackend, TlsConnector};
    use tracing::info;

    pub fn main() {
        tracing_subscriber::fmt::init();

        // ~ parse the command line arguments
        let cfg = match Config::from_cmdline() {
            Ok(cfg) => cfg,
            Err(e) => {
                println!("{}", e);
                process::exit(1);
            }
        };

        let mut builder = TlsConnector::builder().with_backend(cfg.tls_backend);
        match (cfg.client_cert, cfg.client_key) {
            (Some(ccert), Some(ckey)) => {
                info!("loading cert-file={}, key-file={}", ccert, ckey);

                builder = match builder.with_client_auth_pem_files(&ccert, &ckey) {
                    Ok(b) => b,
                    Err(e) => {
                        eprintln!("Failed to load client auth PEM ({ccert}, {ckey}): {e}");
                        process::exit(1);
                    }
                };
            }
            (Some(_), None) | (None, Some(_)) => {
                eprintln!("Both --client-cert and --client-key must be provided together.");
                process::exit(1);
            }
            (None, None) => {}
        }

        if let Some(ca_cert) = cfg.ca_cert {
            info!("loading ca-file={}", ca_cert);

            builder = match builder.add_ca_certs_pem_file(&ca_cert) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("Failed to load CA cert PEM ({ca_cert}): {e}");
                    process::exit(1);
                }
            };
        }

        let connector = match builder.build() {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Failed to build TLS connector: {e}");
                process::exit(1);
            }
        };
        info!("using TLS backend={:?}", connector.backend());

        // ~ instantiate KafkaClient with the configured TLS setup
        let mut client = KafkaClient::new_secure(
            cfg.brokers,
            SecurityConfig::new(connector).with_hostname_verification(cfg.verify_hostname),
        );

        // ~ communicate with the brokers
        match client.load_metadata_all() {
            Err(e) => {
                println!("{:?}", e);
                drop(client);
                process::exit(1);
            }
            Ok(_) => {
                // ~ at this point we have successfully loaded
                // metadata via a secured connection to one of the
                // specified brokers

                if client.topics().is_empty() {
                    println!("No topics available!");
                } else {
                    // ~ now let's communicate with all the brokers in
                    // the cluster our topics are spread over

                    let topics: Vec<String> = client.topics().names().map(Into::into).collect();
                    match client.fetch_offsets(topics.as_slice(), FetchOffset::Latest) {
                        Err(e) => {
                            println!("{:?}", e);
                            drop(client);
                            process::exit(1);
                        }
                        Ok(toffsets) => {
                            println!("Topic offsets:");
                            for (topic, mut offs) in toffsets {
                                offs.sort_by_key(|x| x.partition);
                                println!("{}", topic);
                                for off in offs {
                                    println!("\t{}: {:?}", off.partition, off.offset);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    struct Config {
        brokers: Vec<String>,
        client_cert: Option<String>,
        client_key: Option<String>,
        ca_cert: Option<String>,
        verify_hostname: bool,
        tls_backend: TlsBackend,
    }

    impl Config {
        fn from_cmdline() -> Result<Config, String> {
            let mut opts = getopts::Options::new();
            opts.optflag("h", "help", "Print this help screen");
            opts.optopt(
                "",
                "brokers",
                "Specify kafka brokers (comma separated)",
                "HOSTS",
            );
            opts.optopt("", "ca-cert", "Specify the trusted CA certificates", "FILE");
            opts.optopt("", "client-cert", "Specify the client certificate", "FILE");
            opts.optopt(
                "",
                "client-key",
                "Specify key for the client certificate",
                "FILE",
            );
            opts.optopt(
                "",
                "tls-backend",
                "Specify TLS backend (rustls or openssl)",
                "BACKEND",
            );
            opts.optflag(
                "",
                "no-hostname-verification",
                "Do not perform server hostname verification (insecure!)",
            );

            let args: Vec<_> = env::args().collect();
            let m = match opts.parse(&args[1..]) {
                Ok(m) => m,
                Err(e) => return Err(format!("{}", e)),
            };

            if m.opt_present("help") {
                let brief = format!("{} [options]", args[0]);
                return Err(opts.usage(&brief));
            };

            let brokers = m
                .opt_str("brokers")
                .map(|s| {
                    s.split(',')
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or_else(|| vec!["localhost:9094".into()]);
            if brokers.is_empty() {
                return Err("Invalid --brokers specified!".to_owned());
            }

            let tls_backend = match m.opt_str("tls-backend").as_deref() {
                None => TlsBackend::default(),
                #[cfg(feature = "rustls")]
                Some("rustls") => TlsBackend::Rustls,
                #[cfg(feature = "openssl")]
                Some("openssl") => TlsBackend::OpenSsl,
                Some(other) => {
                    return Err(format!("Unsupported or disabled --tls-backend={other:?}"));
                }
            };

            Ok(Config {
                brokers,
                client_cert: m.opt_str("client-cert"),
                client_key: m.opt_str("client-key"),
                ca_cert: m.opt_str("ca-cert"),
                verify_hostname: !m.opt_present("no-hostname-verification"),
                tls_backend,
            })
        }
    }
}

#[cfg(not(any(feature = "rustls", feature = "openssl")))]
mod example {
    use std::process;

    pub fn main() {
        println!(
            "example relevant only with the \"security\", \"rustls\", or \"openssl\" feature enabled!"
        );
        process::exit(1);
    }
}
