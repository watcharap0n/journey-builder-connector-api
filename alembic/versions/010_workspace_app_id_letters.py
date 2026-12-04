"""Workspace app id may hold lowercase letters as well as digits.

The pipeline database already widened this CHECK in its own migration 058 (same table);
this revision records it for the connector schema and is safe to run either way.
"""

from alembic import op

revision = "010_workspace_app_id_letters"
down_revision = "009_retail_dataset_types"
branch_labels = None
depends_on = None

NAME = "ck_workspace_workspace_app_id_decimal"


def _set(pattern: str) -> None:
    op.execute(f"ALTER TABLE platform.workspace DROP CONSTRAINT IF EXISTS {NAME}")
    op.execute(
        f"ALTER TABLE platform.workspace ADD CONSTRAINT {NAME} "
        f"CHECK (app_id IS NULL OR (app_id ~ '{pattern}' AND length(app_id) <= 97))"
    )


def upgrade() -> None:
    _set("^[a-z0-9]+$")


def downgrade() -> None:
    _set("^[0-9]+$")
