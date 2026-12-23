use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

impl MigrationTrait for Migration {
    fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.alter_table(
            Table::alter()
                .table(Transfer::Table)
                .add_column(
                    ColumnDef::new(Transfer::ReceiveAmountPolicy)
                        .tiny_unsigned()
                        .null(),
                )
                .to_owned(),
        )?;

        Ok(())
    }

    fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.alter_table(
            Table::alter()
                .table(Transfer::Table)
                .drop_column(Transfer::ReceiveAmountPolicy)
                .to_owned(),
        )?;

        Ok(())
    }
}

#[derive(DeriveIden)]
enum Transfer {
    Table,
    ReceiveAmountPolicy,
}
