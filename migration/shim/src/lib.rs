//! Synchronous stand-in for sea-orm-migration 2.0.4: the trait, the manager and `up`.
pub mod schema;
pub mod util;
pub use sea_orm::{self, DbErr, sea_query};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, QueryResult, Statement, StatementBuilder, sea_query::*,
};
pub mod prelude {
    pub use crate::{MigrationName, MigrationTrait, MigratorTrait, SchemaManager};
    pub use sea_orm::{
        self, ConnectionTrait, DbErr, DeriveIden, DeriveMigrationName,
        sea_query::{self, *},
    };
}
pub trait MigrationName {
    fn name(&self) -> &str;
}
pub trait MigrationTrait: MigrationName + Send + Sync {
    fn up(&self, manager: &SchemaManager) -> Result<(), DbErr>;
    fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Err(DbErr::Migration("down".into()))
    }
}
pub struct SchemaManager<'c> {
    conn: &'c DatabaseConnection,
}
macro_rules! ddl { ($($f:ident $t:ty),*) => { $(pub fn $f(&self, s: $t) -> Result<(), DbErr> { self.exec_stmt(s) })* } }
impl<'c> SchemaManager<'c> {
    pub fn exec_stmt<S: StatementBuilder>(&self, s: S) -> Result<(), DbErr> {
        self.conn.execute(&s).map(|_| ())
    }
    pub fn get_connection(&self) -> &DatabaseConnection {
        self.conn
    }
    pub fn get_database_backend(&self) -> sea_orm::DbBackend {
        self.conn.get_database_backend()
    }
    ddl!(create_table TableCreateStatement, create_index IndexCreateStatement, alter_table TableAlterStatement, drop_table TableDropStatement, rename_table TableRenameStatement, drop_index IndexDropStatement);
}
pub trait MigratorTrait {
    fn migrations() -> Vec<Box<dyn MigrationTrait>>;
    fn get_pending_migrations(
        db: &DatabaseConnection,
    ) -> Result<Vec<Box<dyn MigrationTrait>>, DbErr> {
        db.execute_unprepared("CREATE TABLE IF NOT EXISTS \"seaql_migrations\" ( \"version\" varchar NOT NULL PRIMARY KEY, \"applied_at\" integer NOT NULL )")?;
        let rows: Vec<QueryResult> = db.query_all_raw(Statement::from_string(
            sea_orm::DbBackend::Sqlite,
            "SELECT version FROM seaql_migrations",
        ))?;
        let done: Vec<String> = rows
            .iter()
            .map(|r| r.try_get("", "version"))
            .collect::<Result<_, _>>()?;
        if let Some(unknown) = done
            .iter()
            .find(|d| !Self::migrations().iter().any(|m| m.name() == *d))
        {
            return Err(DbErr::Migration(format!("unknown migration {unknown}")));
        }
        Ok(Self::migrations()
            .into_iter()
            .filter(|m| !done.iter().any(|d| d == m.name()))
            .collect())
    }
    fn up(db: &DatabaseConnection) -> Result<(), DbErr> {
        db.execute_unprepared("BEGIN")?;
        let res = Self::up_all(db).and_then(|()| db.execute_unprepared("COMMIT").map(|_| ()));
        if res.is_err() {
            db.execute_unprepared("ROLLBACK")?;
        }
        res
    }
    fn up_all(db: &DatabaseConnection) -> Result<(), DbErr> {
        for m in Self::get_pending_migrations(db)? {
            m.up(&SchemaManager { conn: db })?;
            db.execute_unprepared(&format!(
                "INSERT INTO seaql_migrations (version, applied_at) VALUES ('{}', unixepoch())",
                m.name()
            ))?;
        }
        Ok(())
    }
}
