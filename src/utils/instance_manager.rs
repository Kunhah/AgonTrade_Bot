use std::env;
use uuid::Uuid;
use anyhow::Result;

#[derive(Clone)]
pub struct InstanceManager {
    pub instance_id: String,
}

impl InstanceManager {
    pub fn new() -> Result<Self> {
        let instance_id = Self::generate_instance_id()?;
        println!("🔧 Instance ID: {}", instance_id);
        
        Ok(Self { instance_id })
    }

    fn generate_instance_id() -> Result<String> {
        // Try different methods to get a unique instance ID
        
        // 1. Check environment variable (for Kubernetes/Docker)
        if let Ok(instance_id) = env::var("INSTANCE_ID") {
            return Ok(format!("env-{}", instance_id));
        }

        // 2. Check Kubernetes pod name
        if let Ok(pod_name) = env::var("POD_NAME") {
            return Ok(format!("k8s-{}", pod_name));
        }

        // 3. Check hostname (for Docker containers)
        if let Ok(hostname) = env::var("HOSTNAME") {
            if !hostname.is_empty() && hostname != "localhost" {
                return Ok(format!("host-{}", hostname));
            }
        }

        // 4. Try to get system hostname
        if let Ok(hostname) = hostname::get() {
            if let Some(hostname_str) = hostname.to_str() {
                if !hostname_str.is_empty() && hostname_str != "localhost" {
                    let uuid = Uuid::new_v4().to_string();
                    let suffix = uuid.split('-').next().unwrap_or("0000");
                    return Ok(format!("sys-{}-{}", hostname_str, suffix));
                }
            }
        }

        // 5. Generate UUID as fallback
        let uuid = Uuid::new_v4().to_string().split('-').take(2).collect::<Vec<_>>().join("-");
        Ok(format!("uuid-{}", uuid))
    }

    pub fn get_instance_id(&self) -> &str {
        &self.instance_id
    }
}

impl Default for InstanceManager {
    fn default() -> Self {
        Self::new().expect("Failed to create instance manager")
    }
}