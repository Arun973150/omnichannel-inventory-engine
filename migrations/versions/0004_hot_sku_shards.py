"""split hot stock rows into shards

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-04 21:10:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

OLD_CAP = "reserved + sold <= GREATEST(on_hand - safety_stock, 0)"
NEW_CAP = "reserved + sold + allotted <= GREATEST(on_hand - safety_stock, 0)"


def upgrade() -> None:
    op.add_column("stock", sa.Column("allotted", sa.Integer(), server_default="0", nullable=False))
    op.create_check_constraint(op.f("ck_stock_allotted_non_negative"), "stock", "allotted >= 0")
    op.drop_constraint(op.f("ck_stock_no_oversell"), "stock", type_="check")
    op.create_check_constraint(op.f("ck_stock_no_oversell"), "stock", NEW_CAP)

    op.create_table(
        "stock_shards",
        sa.Column("sku", sa.String(length=64), nullable=False),
        sa.Column("node_id", sa.String(length=32), nullable=False),
        sa.Column("shard", sa.SmallInteger(), nullable=False),
        sa.Column("allotted", sa.Integer(), server_default="0", nullable=False),
        sa.Column("reserved", sa.Integer(), server_default="0", nullable=False),
        sa.Column("sold", sa.Integer(), server_default="0", nullable=False),
        sa.CheckConstraint("reserved >= 0", name=op.f("ck_stock_shards_reserved_non_negative")),
        sa.CheckConstraint("sold >= 0", name=op.f("ck_stock_shards_sold_non_negative")),
        sa.CheckConstraint(
            "reserved + sold <= allotted", name=op.f("ck_stock_shards_within_allotment")
        ),
        sa.ForeignKeyConstraint(
            ["sku", "node_id"],
            ["stock.sku", "stock.node_id"],
            name="fk_stock_shards_stock",
        ),
        sa.PrimaryKeyConstraint("sku", "node_id", "shard", name=op.f("pk_stock_shards")),
    )
    op.add_column("reservation_lines", sa.Column("shard", sa.SmallInteger(), nullable=True))
    op.add_column("stock_ledger", sa.Column("shard", sa.SmallInteger(), nullable=True))


def downgrade() -> None:
    op.drop_column("stock_ledger", "shard")
    op.drop_column("reservation_lines", "shard")
    op.drop_table("stock_shards")
    op.drop_constraint(op.f("ck_stock_no_oversell"), "stock", type_="check")
    op.create_check_constraint(op.f("ck_stock_no_oversell"), "stock", OLD_CAP)
    op.drop_constraint(op.f("ck_stock_allotted_non_negative"), "stock", type_="check")
    op.drop_column("stock", "allotted")
