use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

impl MigrationTrait for Migration {
    fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.create_index(
            sea_query::Index::create()
                .name("idx-assettransfer-batchtransferidx")
                .table(AssetTransfer::Table)
                .col(AssetTransfer::BatchTransferIdx)
                .if_not_exists()
                .clone(),
        )?;

        manager.create_index(
            sea_query::Index::create()
                .name("idx-transfer-assettransferidx")
                .table(Transfer::Table)
                .col(Transfer::AssetTransferIdx)
                .if_not_exists()
                .clone(),
        )?;

        manager.create_index(
            sea_query::Index::create()
                .name("idx-batchtransfer-txid")
                .table(BatchTransfer::Table)
                .col(BatchTransfer::Txid)
                .if_not_exists()
                .clone(),
        )?;

        Ok(())
    }

    fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.drop_index(
            sea_query::Index::drop()
                .name("idx-batchtransfer-txid")
                .table(BatchTransfer::Table)
                .to_owned(),
        )?;

        manager.drop_index(
            sea_query::Index::drop()
                .name("idx-transfer-assettransferidx")
                .table(Transfer::Table)
                .to_owned(),
        )?;

        manager.drop_index(
            sea_query::Index::drop()
                .name("idx-assettransfer-batchtransferidx")
                .table(AssetTransfer::Table)
                .to_owned(),
        )?;

        Ok(())
    }
}

#[derive(DeriveIden)]
enum AssetTransfer {
    Table,
    BatchTransferIdx,
}

#[derive(DeriveIden)]
enum Transfer {
    Table,
    AssetTransferIdx,
}

#[derive(DeriveIden)]
enum BatchTransfer {
    Table,
    Txid,
}
