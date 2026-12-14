select
    logical_date as snapshot_date,
    logical_date::text as snapshot_label,
    vendor,
    board_slug,
    status,
    case
        when status in ('failed', 'suspicious') then
            coalesce(nullif(trim(failure_reason), ''), 'Reason not recorded')
        else failure_reason
    end as failure_reason
from ods.board_status