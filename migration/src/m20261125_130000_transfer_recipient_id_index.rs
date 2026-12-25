use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

impl MigrationTrait for Migration {
    fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.create_index(
            sea_query::Index::create()
                .name("idx-transfer-recipientid")
                .table(Transfer::Table)
                .col(Transfer::RecipientId)
                .if_not_exists()
                .clone(),
        )?;

        Ok(())
    }

    fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.drop_index(
            sea_query::Index::drop()
                .name("idx-transfer-recipientid")
                .table(Transfer::Table)
                .to_owned(),
        )?;

        Ok(())
    }
}

#[derive(DeriveIden)]
enum Transfer {
    Table,
    RecipientId,
}
