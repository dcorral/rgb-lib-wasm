use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

impl MigrationTrait for Migration {
    fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.create_index(
            sea_query::Index::create()
                .name("idx-txo-pendingwitness")
                .table(Txo::Table)
                .col(Txo::PendingWitness)
                .and_where(Expr::col(Txo::PendingWitness).eq(true))
                .clone(),
        )?;
        manager.create_index(
            sea_query::Index::create()
                .name("idx-coloring-txoidx")
                .table(Coloring::Table)
                .col(Coloring::TxoIdx)
                .clone(),
        )?;

        Ok(())
    }

    fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.drop_index(
            sea_query::Index::drop()
                .name("idx-coloring-txoidx")
                .table(Coloring::Table)
                .to_owned(),
        )?;
        manager.drop_index(
            sea_query::Index::drop()
                .name("idx-txo-pendingwitness")
                .table(Txo::Table)
                .to_owned(),
        )?;

        Ok(())
    }
}

#[derive(DeriveIden)]
enum Txo {
    Table,
    PendingWitness,
}

#[derive(DeriveIden)]
enum Coloring {
    Table,
    TxoIdx,
}
