use chrono::Utc;
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS};
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use std::collections::HashMap;
use std::env;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

#[derive(Clone)]
struct AutoUpdateConfig {
    enabled: bool,
    cooldown_secs: u64,
    courtesy_delay_secs: i32,
    cooldowns: Arc<Mutex<HashMap<String, Instant>>>,
    publish_limiter: Arc<Semaphore>,
}

fn parse_semver(v: &str) -> (u32, u32, u32) {
    let clean = v.trim().trim_start_matches(|c| c == 'v' || c == 'V');
    let mut parts = clean.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    )
}

#[derive(Debug, Clone)]
struct RunningCampaign {
    id: i32,
    name: String,
    target_version: String,
    command: String,
    max_in_flight: i32,
    fast_lane_ratio: f32,
    job_timeout_secs: i32,
    max_attempts: i32,
    max_failure_rate: f32,
    min_samples_for_breaker: i32,
    auto_enroll_on_connect: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();

    let db_url = env::var("DATABASE_CONNECTION_STRING")
        .or_else(|_| env::var("DATABASE_URL"))
        .expect("DATABASE_CONNECTION_STRING or DATABASE_URL must be set");

    let mqtt_host = env::var("MQTT_HOST").unwrap_or_else(|_| "localhost".to_string());
    let mqtt_port: u16 = env::var("MQTT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1883);
    let mqtt_user = env::var("MQTT_USER").ok();
    let mqtt_pass = env::var("MQTT_PASS").ok();
    let instance_id = env::var("OTA_INSTANCE_ID")
        .unwrap_or_else(|_| format!("ota-orch-{}", Utc::now().timestamp() % 100000));

    let dispatch_interval_ms: u64 = env::var("OTA_DISPATCH_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000);
    let max_publish_per_sec: usize = env::var("OTA_MAX_PUBLISH_PER_SEC")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50)
        .max(1);
    let connect_courtesy_delay_secs: i32 = env::var("OTA_CONNECT_DELAY_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let auto_update_on_connect: bool = env::var("OTA_AUTO_UPDATE_ON_CONNECT")
        .ok()
        .map(|v| !matches!(v.trim().to_lowercase().as_str(), "0" | "false" | "no" | "off"))
        .unwrap_or(true);
    let auto_update_cooldown_secs: u64 = env::var("OTA_AUTO_UPDATE_COOLDOWN_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let auto_update_max_concurrent: usize = env::var("OTA_AUTO_UPDATE_MAX_CONCURRENT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50)
        .max(1);

    let auto_update_cfg = AutoUpdateConfig {
        enabled: auto_update_on_connect,
        cooldown_secs: auto_update_cooldown_secs,
        courtesy_delay_secs: connect_courtesy_delay_secs,
        cooldowns: Arc::new(Mutex::new(HashMap::new())),
        publish_limiter: Arc::new(Semaphore::new(auto_update_max_concurrent)),
    };

    let pool = PgPoolOptions::new()
        .max_connections(15)
        .connect(&db_url)
        .await?;

    let mut mqtt_opts = MqttOptions::new(&instance_id, &mqtt_host, mqtt_port);
    mqtt_opts.set_keep_alive(Duration::from_secs(15));
    if let (Some(u), Some(p)) = (mqtt_user, mqtt_pass) {
        mqtt_opts.set_credentials(u, p);
    }

    let (mqtt_client, mut eventloop) = AsyncClient::new(mqtt_opts, 1024);

    println!(
        "🚀 iot_ota_orchestrator started (id={}, mqtt={}:{}, dispatch={}ms, cap={}/s, auto_update_on_connect={}, cooldown={}s, delay={}s)",
        instance_id,
        mqtt_host,
        mqtt_port,
        dispatch_interval_ms,
        max_publish_per_sec,
        auto_update_cfg.enabled,
        auto_update_cfg.cooldown_secs,
        auto_update_cfg.courtesy_delay_secs
    );

    // 1. Spawn Dispatcher Loop (Priority + Fast Lane + SKIP LOCKED)
    let dispatch_pool = pool.clone();
    let dispatch_mqtt = mqtt_client.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(dispatch_interval_ms));
        loop {
            interval.tick().await;
            if let Err(e) =
                run_dispatcher_tick(&dispatch_pool, &dispatch_mqtt, max_publish_per_sec).await
            {
                eprintln!("[DISPATCH] Error: {:?}", e);
            }
        }
    });

    // 2. Spawn Watchdog (4-min timeout + backoff retries) & Circuit Breaker Loop
    let watchdog_pool = pool.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        loop {
            interval.tick().await;
            if let Err(e) = run_watchdog_and_breaker(&watchdog_pool).await {
                eprintln!("[WATCHDOG] Error: {:?}", e);
            }
        }
    });

    // 3. MQTT Event Loop (Shared subscriptions for horizontal scaling)
    let sub_client = mqtt_client.clone();
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                println!("[MQTT] Connected to broker. Subscribing to OTA logs & EMQX connect events...");
                let sc = sub_client.clone();
                tokio::spawn(async move {
                    let _ = sc
                        .subscribe("$share/ota_orchestrator/h/+/log", QoS::AtLeastOnce)
                        .await;
                    let _ = sc
                        .subscribe(
                            "$share/ota_orchestrator/$SYS/brokers/+/clients/+/connected",
                            QoS::AtMostOnce,
                        )
                        .await;
                });
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                let topic = publish.topic;
                let payload = match String::from_utf8(publish.payload.to_vec()) {
                    Ok(p) => p,
                    Err(_) => continue,
                };

                if topic.starts_with("h/") && topic.ends_with("/log") {
                    let pool_c = pool.clone();
                    tokio::spawn(async move {
                        handle_device_ota_log(&pool_c, &topic, &payload).await;
                    });
                } else if topic.starts_with("$SYS/brokers/") && topic.ends_with("/connected") {
                    let pool_c = pool.clone();
                    let mqtt_c = mqtt_client.clone();
                    let auto_c = auto_update_cfg.clone();
                    tokio::spawn(async move {
                        handle_emqx_client_connected(&pool_c, &mqtt_c, &topic, &payload, &auto_c)
                            .await;
                    });
                }
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("[MQTT] Eventloop error: {:?}. Reconnecting in 3s...", e);
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
}

async fn load_running_campaigns(pool: &PgPool) -> Result<Vec<RunningCampaign>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT id, name, target_version, command, max_in_flight, fast_lane_ratio,
               job_timeout_secs, max_attempts, max_failure_rate,
               min_samples_for_breaker, auto_enroll_on_connect
        FROM ota_campaigns
        WHERE status = 'running'
        ORDER BY id ASC
        "#,
    )
    .fetch_all(pool)
    .await?;

    let mut campaigns = Vec::with_capacity(rows.len());
    for r in rows {
        campaigns.push(RunningCampaign {
            id: r.try_get("id")?,
            name: r.try_get("name")?,
            target_version: r.try_get("target_version")?,
            command: r.try_get("command")?,
            max_in_flight: r.try_get("max_in_flight")?,
            fast_lane_ratio: r.try_get("fast_lane_ratio")?,
            job_timeout_secs: r.try_get("job_timeout_secs")?,
            max_attempts: r.try_get("max_attempts")?,
            max_failure_rate: r.try_get("max_failure_rate")?,
            min_samples_for_breaker: r.try_get("min_samples_for_breaker")?,
            auto_enroll_on_connect: r.try_get("auto_enroll_on_connect")?,
        });
    }
    Ok(campaigns)
}

async fn run_dispatcher_tick(
    pool: &PgPool,
    mqtt: &AsyncClient,
    max_publish_per_sec: usize,
) -> Result<(), sqlx::Error> {
    let campaigns = load_running_campaigns(pool).await?;
    if campaigns.is_empty() {
        return Ok(());
    }

    let mut remaining_budget = max_publish_per_sec as i64;
    let per_msg_delay = Duration::from_millis((1000 / max_publish_per_sec.max(1)) as u64);

    for c in campaigns {
        if remaining_budget <= 0 {
            break;
        }

        // Count current in-flight (total & fast-lane vs normal)
        let in_flight_total: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::bigint
            FROM ota_jobs
            WHERE campaign_id = $1 AND status IN ('dispatched', 'downloading')
            "#,
        )
        .bind(c.id)
        .fetch_one(pool)
        .await?;

        let free_total = (c.max_in_flight as i64 - in_flight_total).max(0);
        if free_total == 0 {
            continue;
        }

        // Reserve fast_lane_ratio of max_in_flight for priority >= 100 (newly connected devices)
        let fast_lane_reserved =
            ((c.max_in_flight as f32) * c.fast_lane_ratio.clamp(0.0, 0.9)).ceil() as i64;
        let normal_cap = (c.max_in_flight as i64 - fast_lane_reserved).max(0);
        let in_flight_normal: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::bigint
            FROM ota_jobs
            WHERE campaign_id = $1
              AND status IN ('dispatched', 'downloading')
              AND priority < 100
            "#,
        )
        .bind(c.id)
        .fetch_one(pool)
        .await?;

        let fast_slots = free_total.min(remaining_budget);
        let claimed_fast = claim_pending_jobs(pool, c.id, true, fast_slots).await?;

        let mut claimed = claimed_fast;
        remaining_budget -= claimed.len() as i64;

        let free_after_fast = (free_total - claimed.len() as i64).max(0);
        let normal_slots = (normal_cap - in_flight_normal)
            .max(0)
            .min(free_after_fast)
            .min(remaining_budget);

        if normal_slots > 0 {
            let claimed_normal = claim_pending_jobs(pool, c.id, false, normal_slots).await?;
            remaining_budget -= claimed_normal.len() as i64;
            claimed.extend(claimed_normal);
        }

        for (job_id, mac, priority) in claimed {
            let topic = format!("h/{}/cmd", mac);
            match mqtt
                .publish(&topic, QoS::AtLeastOnce, false, c.command.as_bytes())
                .await
            {
                Ok(_) => {
                    println!(
                        "[DISPATCH] Campaign #{} ({} -> v{}) sent '{}' to {} (job={}, priority={})",
                        c.id, c.name, c.target_version, c.command, mac, job_id, priority
                    );
                }
                Err(e) => {
                    eprintln!(
                        "[DISPATCH] Failed publishing to {} (job={}): {:?}",
                        topic, job_id, e
                    );
                    let _ = sqlx::query(
                        r#"
                        UPDATE ota_jobs
                        SET status = 'pending',
                            not_before = CURRENT_TIMESTAMP + INTERVAL '30 seconds',
                            last_error = $2,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE id = $1
                        "#,
                    )
                    .bind(job_id)
                    .bind(format!("MQTT publish failed: {}", e))
                    .execute(pool)
                    .await;
                }
            }
            if per_msg_delay.as_millis() > 0 {
                tokio::time::sleep(per_msg_delay).await;
            }
        }
    }

    Ok(())
}

async fn claim_pending_jobs(
    pool: &PgPool,
    campaign_id: i32,
    fast_lane_only: bool,
    limit: i64,
) -> Result<Vec<(i64, String, i16)>, sqlx::Error> {
    if limit <= 0 {
        return Ok(Vec::new());
    }

    let rows = sqlx::query(
        r#"
        WITH picked AS (
            SELECT j.id
            FROM ota_jobs j
            JOIN devices d ON d.id = j.device_id AND d.deleted_at IS NULL
            WHERE j.campaign_id = $1
              AND j.status = 'pending'
              AND d.is_online = TRUE
              AND (j.not_before IS NULL OR j.not_before <= CURRENT_TIMESTAMP)
              AND (($2 = TRUE AND j.priority >= 100) OR ($2 = FALSE AND j.priority < 100))
            ORDER BY j.priority DESC, j.created_at ASC
            LIMIT $3
            FOR UPDATE OF j SKIP LOCKED
        )
        UPDATE ota_jobs j
        SET status = 'dispatched',
            attempts = j.attempts + 1,
            dispatched_at = CURRENT_TIMESTAMP,
            updated_at = CURRENT_TIMESTAMP
        FROM picked
        WHERE j.id = picked.id
        RETURNING j.id, j.mac_address, j.priority
        "#,
    )
    .bind(campaign_id)
    .bind(fast_lane_only)
    .bind(limit)
    .fetch_all(pool)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push((
            r.try_get("id")?,
            r.try_get("mac_address")?,
            r.try_get("priority")?,
        ));
    }
    Ok(out)
}

async fn handle_emqx_client_connected(
    pool: &PgPool,
    mqtt: &AsyncClient,
    topic: &str,
    payload: &str,
    auto_cfg: &AutoUpdateConfig,
) {
    let courtesy_delay_secs = auto_cfg.courtesy_delay_secs;
    // Topic: $SYS/brokers/<node>/clients/<clientid>/connected
    let json_val = serde_json::from_str::<serde_json::Value>(payload).ok();
    let mac_candidate = json_val
        .as_ref()
        .and_then(|v| v.get("username").and_then(|u| u.as_str()))
        .or_else(|| {
            json_val
                .as_ref()
                .and_then(|v| v.get("clientid").and_then(|c| c.as_str()))
        })
        .or_else(|| {
            let parts: Vec<&str> = topic.split('/').collect();
            if parts.len() >= 5 {
                Some(parts[4])
            } else {
                None
            }
        });

    let Some(raw_mac) = mac_candidate else {
        return;
    };
    let mac_lower = raw_mac.trim().to_lowercase();
    // Ignore non-MAC system clients (usr_api, usr_ingestor, ota-orch-*, etc.)
    if !mac_lower.contains(':') || mac_lower.len() != 17 {
        return;
    }

    // Mark device online immediately
    let device_row = match sqlx::query(
        r#"
        UPDATE devices
        SET is_online = TRUE, last_seen_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
        WHERE LOWER(mac_address) = $1 AND deleted_at IS NULL
        RETURNING id, type_id, hw_version, fw_version, tenant_id
        "#,
    )
    .bind(&mac_lower)
    .fetch_optional(pool)
    .await
    {
        Ok(Some(r)) => r,
        _ => return,
    };

    let device_id: i32 = match device_row.try_get("id") {
        Ok(id) => id,
        Err(_) => return,
    };
    let device_type_id: Option<i32> = device_row.try_get("type_id").ok().flatten();
    let hw_version: Option<String> = device_row.try_get("hw_version").ok().flatten();
    let fw_version: Option<String> = device_row.try_get("fw_version").ok().flatten();
    let tenant_id: i32 = device_row.try_get("tenant_id").unwrap_or(1);

    // 1. Boost existing pending jobs for this device to Fast Lane (priority = 100)
    let boosted = sqlx::query(
        r#"
        UPDATE ota_jobs j
        SET priority = GREATEST(j.priority, 100),
            not_before = GREATEST(
                COALESCE(j.not_before, CURRENT_TIMESTAMP),
                CURRENT_TIMESTAMP + make_interval(secs => $2)
            ),
            updated_at = CURRENT_TIMESTAMP
        FROM ota_campaigns c
        WHERE j.campaign_id = c.id
          AND c.status = 'running'
          AND j.device_id = $1
          AND j.status = 'pending'
        "#,
    )
    .bind(device_id)
    .bind(courtesy_delay_secs as f64)
    .execute(pool)
    .await;

    let mut handled_by_campaign = false;
    if let Ok(res) = boosted {
        if res.rows_affected() > 0 {
            handled_by_campaign = true;
            println!(
                "[CONNECT] {} connected -> boosted {} pending OTA job(s) to Fast Lane (priority=100)",
                mac_lower,
                res.rows_affected()
            );
        }
    }

    // 2. Auto-enroll into matching running campaigns with auto_enroll_on_connect = TRUE
    if let Some(dtype_id) = device_type_id {
        let enrolled = sqlx::query(
            r#"
            INSERT INTO ota_jobs (campaign_id, device_id, mac_address, status, priority, not_before)
            SELECT c.id, $1, $2, 'pending', 100, CURRENT_TIMESTAMP + make_interval(secs => $6)
            FROM ota_campaigns c
            WHERE c.status = 'running'
              AND c.auto_enroll_on_connect = TRUE
              AND c.target_device_type_id = $3
              AND (c.target_hw_version IS NULL OR c.target_hw_version = $4)
              AND (
                  c.target_tenant_id IS NULL
                  OR EXISTS (
                      SELECT 1 FROM tenant_closures tc
                      WHERE tc.ancestor_id = c.target_tenant_id AND tc.descendant_id = $5
                  )
              )
              AND (c.command = 'uf' OR COALESCE($7, '') <> c.target_version)
            ON CONFLICT (campaign_id, device_id) DO NOTHING
            "#,
        )
        .bind(device_id)
        .bind(&mac_lower)
        .bind(dtype_id)
        .bind(hw_version.as_deref())
        .bind(tenant_id)
        .bind(courtesy_delay_secs as f64)
        .bind(fw_version.as_deref())
        .execute(pool)
        .await;

        if let Ok(res) = enrolled {
            if res.rows_affected() > 0 {
                handled_by_campaign = true;
                println!(
                    "[CONNECT] {} auto-enrolled into {} running campaign(s) at Fast Lane (priority=100)",
                    mac_lower,
                    res.rows_affected()
                );
            }
        }
    }

    // 3. Always-on Auto-Update on Connect (sends 'u' when a newer active firmware release exists)
    if !auto_cfg.enabled || handled_by_campaign {
        return;
    }

    // Skip if device already has an active in-flight campaign job
    let has_in_flight: bool = sqlx::query_scalar(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM ota_jobs
            WHERE device_id = $1 AND status IN ('dispatched', 'downloading')
        )
        "#,
    )
    .bind(device_id)
    .fetch_one(pool)
    .await
    .unwrap_or(false);

    if has_in_flight {
        return;
    }

    let Some(dtype_id) = device_type_id else {
        println!("[AUTO_OTA] {} skipped: device has no type_id", mac_lower);
        return;
    };

    let active_release_version: Option<String> = sqlx::query_scalar(
        r#"
        SELECT version
        FROM firmware_releases
        WHERE device_type_id = $1 AND is_active = TRUE
        ORDER BY created_at DESC
        LIMIT 1
        "#,
    )
    .bind(dtype_id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();

    let Some(target_ver) = active_release_version else {
        return;
    };

    if let Some(ref current_fw) = fw_version {
        let trimmed = current_fw.trim();
        if !trimmed.is_empty() && parse_semver(trimmed) >= parse_semver(&target_ver) {
            return;
        }
    }

    // Per-MAC cooldown check to prevent update storms on reconnect / reboot loops
    {
        let mut map = auto_cfg.cooldowns.lock().unwrap_or_else(|e| e.into_inner());
        let cooldown = Duration::from_secs(auto_cfg.cooldown_secs);
        if let Some(last_sent) = map.get(&mac_lower) {
            if last_sent.elapsed() < cooldown {
                return;
            }
        }
        if map.len() > 10_000 {
            map.retain(|_, ts| ts.elapsed() < cooldown);
        }
        map.insert(mac_lower.clone(), Instant::now());
    }

    let delay_secs = courtesy_delay_secs.max(0) as u64;
    let mqtt_c = mqtt.clone();
    let limiter = auto_cfg.publish_limiter.clone();
    let cooldowns = auto_cfg.cooldowns.clone();
    let mac_task = mac_lower.clone();
    let fw_display = fw_version.unwrap_or_else(|| "unknown".to_string());

    tokio::spawn(async move {
        if delay_secs > 0 {
            tokio::time::sleep(Duration::from_secs(delay_secs)).await;
        }
        let Ok(_permit) = limiter.acquire_owned().await else {
            return;
        };
        let cmd_topic = format!("h/{}/cmd", mac_task);
        match mqtt_c
            .publish(&cmd_topic, QoS::AtLeastOnce, false, b"u".as_slice())
            .await
        {
            Ok(_) => {
                println!(
                    "[AUTO_OTA] {} (type={}, fw={} -> v{}) sent 'u' to {}",
                    mac_task, dtype_id, fw_display, target_ver, cmd_topic
                );
            }
            Err(e) => {
                eprintln!(
                    "[AUTO_OTA] Failed publishing 'u' to {}: {:?}",
                    cmd_topic, e
                );
                if let Ok(mut map) = cooldowns.lock() {
                    map.remove(&mac_task);
                }
            }
        }
    });
}

async fn handle_device_ota_log(pool: &PgPool, topic: &str, payload: &str) {
    let parts: Vec<&str> = topic.split('/').collect();
    if parts.len() != 3 || parts[0] != "h" || parts[2] != "log" {
        return;
    }
    let mac_lower = parts[1].trim().to_lowercase();

    let msg = serde_json::from_str::<serde_json::Value>(payload)
        .ok()
        .and_then(|v| v.get("m").and_then(|m| m.as_str()).map(|s| s.to_string()))
        .unwrap_or_else(|| payload.to_string());

    if !msg.contains("[OTA]") {
        return;
    }

    if msg.contains("Initiating update") {
        let _ = sqlx::query(
            r#"
            UPDATE ota_jobs
            SET status = 'downloading', updated_at = CURRENT_TIMESTAMP
            WHERE LOWER(mac_address) = $1 AND status = 'dispatched'
            "#,
        )
        .bind(&mac_lower)
        .execute(pool)
        .await;
    } else if msg.contains("firmware update verified") || msg.contains("not rolling back") {
        let updated = sqlx::query(
            r#"
            UPDATE ota_jobs j
            SET status = 'succeeded',
                completed_at = CURRENT_TIMESTAMP,
                last_error = NULL,
                updated_at = CURRENT_TIMESTAMP
            FROM ota_campaigns c
            WHERE j.campaign_id = c.id
              AND LOWER(j.mac_address) = $1
              AND j.status IN ('dispatched', 'downloading')
            RETURNING j.device_id, c.target_version, j.campaign_id
            "#,
        )
        .bind(&mac_lower)
        .fetch_all(pool)
        .await
        .unwrap_or_default();

        if updated.is_empty() {
            // Device verified an Auto-OTA update outside of an explicit campaign: sync devices.fw_version
            let synced: Option<String> = sqlx::query_scalar(
                r#"
                UPDATE devices d
                SET fw_version = latest.version,
                    updated_at = CURRENT_TIMESTAMP
                FROM (
                    SELECT DISTINCT ON (device_type_id) device_type_id, version
                    FROM firmware_releases
                    WHERE is_active = TRUE
                    ORDER BY device_type_id, created_at DESC
                ) latest
                WHERE LOWER(d.mac_address) = $1
                  AND d.deleted_at IS NULL
                  AND d.type_id = latest.device_type_id
                RETURNING latest.version
                "#,
            )
            .bind(&mac_lower)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();

            if let Some(ver) = synced {
                println!("[AUTO_OTA_OK] {} verified firmware (fw={})", mac_lower, ver);
            }
        } else {
            for row in updated {
                let device_id: i32 = row.get("device_id");
                let target_ver: String = row.get("target_version");
                let campaign_id: i32 = row.get("campaign_id");
                let _ = sqlx::query(
                    "UPDATE devices SET fw_version = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1",
                )
                .bind(device_id)
                .bind(&target_ver)
                .execute(pool)
                .await;

                println!(
                    "[OTA_OK] {} succeeded campaign #{} (fw={})",
                    mac_lower, campaign_id, target_ver
                );
            }
        }
    } else if msg.contains("rollback triggered") {
        let _ = sqlx::query(
            r#"
            UPDATE ota_jobs
            SET status = 'rolled_back',
                last_error = $2,
                completed_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE LOWER(mac_address) = $1 AND status IN ('dispatched', 'downloading')
            "#,
        )
        .bind(&mac_lower)
        .bind(&msg)
        .execute(pool)
        .await;
        eprintln!("[OTA_ROLLBACK] {} -> {}", mac_lower, msg);
    } else if msg.contains("Update failed") {
        // Retry with exponential backoff if attempts < max_attempts, otherwise mark failed
        let _ = sqlx::query(
            r#"
            UPDATE ota_jobs j
            SET status = CASE WHEN j.attempts < c.max_attempts THEN 'pending' ELSE 'failed' END,
                not_before = CASE
                    WHEN j.attempts = 1 THEN CURRENT_TIMESTAMP + INTERVAL '2 minutes'
                    WHEN j.attempts = 2 THEN CURRENT_TIMESTAMP + INTERVAL '5 minutes'
                    WHEN j.attempts < c.max_attempts THEN CURRENT_TIMESTAMP + INTERVAL '15 minutes'
                    ELSE NULL
                END,
                completed_at = CASE WHEN j.attempts >= c.max_attempts THEN CURRENT_TIMESTAMP ELSE NULL END,
                last_error = $2,
                updated_at = CURRENT_TIMESTAMP
            FROM ota_campaigns c
            WHERE j.campaign_id = c.id
              AND LOWER(j.mac_address) = $1
              AND j.status IN ('dispatched', 'downloading')
            "#,
        )
        .bind(&mac_lower)
        .bind(&msg)
        .execute(pool)
        .await;
        eprintln!("[OTA_FAIL] {} -> {}", mac_lower, msg);
    }
}

async fn run_watchdog_and_breaker(pool: &PgPool) -> Result<(), sqlx::Error> {
    let campaigns = load_running_campaigns(pool).await?;

    for c in campaigns {
        // 1. Timeout check (default 240s = 4 minutes)
        let timed_out = sqlx::query(
            r#"
            UPDATE ota_jobs
            SET status = CASE WHEN attempts < $2 THEN 'pending' ELSE 'timeout' END,
                not_before = CASE
                    WHEN attempts = 1 THEN CURRENT_TIMESTAMP + INTERVAL '2 minutes'
                    WHEN attempts = 2 THEN CURRENT_TIMESTAMP + INTERVAL '5 minutes'
                    WHEN attempts < $2 THEN CURRENT_TIMESTAMP + INTERVAL '15 minutes'
                    ELSE NULL
                END,
                completed_at = CASE WHEN attempts >= $2 THEN CURRENT_TIMESTAMP ELSE NULL END,
                last_error = $3,
                updated_at = CURRENT_TIMESTAMP
            WHERE campaign_id = $1
              AND status IN ('dispatched', 'downloading')
              AND dispatched_at < CURRENT_TIMESTAMP - make_interval(secs => $4)
            "#,
        )
        .bind(c.id)
        .bind(c.max_attempts as i16)
        .bind(format!("Timeout after {}s without OTA verification", c.job_timeout_secs))
        .bind(c.job_timeout_secs as f64)
        .execute(pool)
        .await?;

        if timed_out.rows_affected() > 0 {
            println!(
                "[WATCHDOG] Campaign #{}: handled {} timed-out job(s) (>{}s)",
                c.id,
                timed_out.rows_affected(),
                c.job_timeout_secs
            );
        }

        // 2. Circuit breaker & auto-complete check
        let stats_row = sqlx::query(
            r#"
            SELECT
                COUNT(*)::bigint AS total,
                COUNT(*) FILTER (WHERE status IN ('pending', 'dispatched', 'downloading'))::bigint AS active,
                COUNT(*) FILTER (WHERE status = 'succeeded')::bigint AS succeeded,
                COUNT(*) FILTER (WHERE status IN ('failed', 'rolled_back', 'timeout'))::bigint AS failed
            FROM ota_jobs
            WHERE campaign_id = $1
            "#,
        )
        .bind(c.id)
        .fetch_one(pool)
        .await?;

        let total: i64 = stats_row.get("total");
        let active: i64 = stats_row.get("active");
        let succeeded: i64 = stats_row.get("succeeded");
        let failed: i64 = stats_row.get("failed");
        let terminal = succeeded + failed;

        if terminal >= c.min_samples_for_breaker as i64 {
            let failure_rate = (failed as f64) / (terminal as f64);
            if failure_rate > c.max_failure_rate as f64 {
                let reason = format!(
                    "Circuit breaker triggered: failure rate {:.1}% ({}/{}) exceeded {:.1}%",
                    failure_rate * 100.0,
                    failed,
                    terminal,
                    c.max_failure_rate * 100.0
                );
                let _ = sqlx::query(
                    r#"
                    UPDATE ota_campaigns
                    SET status = 'paused',
                        pause_reason = $2,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = $1 AND status = 'running'
                    "#,
                )
                .bind(c.id)
                .bind(&reason)
                .execute(pool)
                .await;
                eprintln!("[BREAKER] Campaign #{} ({}) PAUSED: {}", c.id, c.name, reason);
                continue;
            }
        }

        if !c.auto_enroll_on_connect && total > 0 && active == 0 {
            let _ = sqlx::query(
                r#"
                UPDATE ota_campaigns
                SET status = 'completed',
                    completed_at = CURRENT_TIMESTAMP,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = $1 AND status = 'running'
                "#,
            )
            .bind(c.id)
            .execute(pool)
            .await;
            println!("[WATCHDOG] Campaign #{} ({}) COMPLETED!", c.id, c.name);
        }
    }

    Ok(())
}
