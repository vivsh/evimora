use mool as db;

/// Opens a fixture pool with session settings applied at connection startup.
pub async fn connect(
    database_url: &str,
    max_connections: u32,
    settings: &[(&str, &str)],
) -> Result<db::DbPool, db::DbError> {
    let mut conf = db::DbConf::from_url(database_url)?;
    let mut url = url::Url::parse(&conf.url).expect("Mool validated the connection URL");
    for (name, value) in settings {
        url.query_pairs_mut()
            .append_pair(&format!("options[{name}]"), value);
    }
    conf.url = url.into();
    conf.max_connections = max_connections;
    conf.min_connections = 0;
    conf.lazy = false;
    db::DbPool::from_conf(&conf).await
}
