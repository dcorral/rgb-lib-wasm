use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

impl MigrationTrait for Migration {
    fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.alter_table(
            Table::alter()
                .table(Asset::Table)
                .add_column(ColumnDef::new(Asset::RejectListUrl).string().null())
                .to_owned(),
        )?;

        Ok(())
    }

    fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.alter_table(
            Table::alter()
                .table(Asset::Table)
                .drop_column(Asset::RejectListUrl)
                .to_owned(),
        )?;

        Ok(())
    }
}

#[derive(DeriveIden)]
pub enum Asset {
    Table,
    RejectListUrl,
}
