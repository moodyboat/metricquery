"""部署时建立 DWD 与 ODS 字段级释义表。DWD 字段分类和直接标准引用沿用 dim_dwd_standard_map。"""
from . import db


def ensure_table():
    expected = ("dwd_table", "dwd_column", "field_code", "field_label", "ref_standard", "ref_code", "evidence")
    conn = db.connect()
    try:
        cur = conn.cursor()
        try:
            db.execute(cur, """
                CREATE TABLE IF NOT EXISTS dim.dim_dwd_field_enum (
                    dwd_table VARCHAR(60) NOT NULL COMMENT 'DWD物理表名',
                    dwd_column VARCHAR(60) NOT NULL COMMENT 'DWD物理字段名',
                    field_code VARCHAR(120) NOT NULL COMMENT '字段原始枚举值',
                    field_label VARCHAR(240) NOT NULL COMMENT '字段取值中文释义',
                    ref_standard VARCHAR(60) COMMENT '转码参考标准编号',
                    ref_code VARCHAR(120) COMMENT '转码参考标准的码值',
                    evidence VARCHAR(500) NOT NULL COMMENT '核验依据或脚本版本'
                ) DISTRIBUTED BY ('dwd_table') COMMENT='DWD字段级枚举含义与转码依据'
            """)
        finally:
            cur.close()
    finally:
        conn.close()
    actual = db.fetch_all("SELECT column_name FROM information_schema.columns WHERE table_schema='dim' "
                          "AND table_name='dim_dwd_field_enum' ORDER BY ordinal_position")
    if tuple(row[0].lower() for row in actual) != expected:
        raise RuntimeError("DWD 字段枚举表结构与当前版本不一致")


def ensure_ods_table():
    expected = ("ods_table", "ods_column", "field_code", "field_label", "ref_standard", "ref_code", "evidence")
    conn = db.connect()
    try:
        cur = conn.cursor()
        try:
            db.execute(cur, """
                CREATE TABLE IF NOT EXISTS dim.dim_ods_field_enum (
                    ods_table VARCHAR(80) NOT NULL COMMENT 'ODS物理表名',
                    ods_column VARCHAR(60) NOT NULL COMMENT 'ODS物理字段名',
                    field_code VARCHAR(120) NOT NULL COMMENT '字段原始枚举值',
                    field_label VARCHAR(240) NOT NULL COMMENT '字段取值中文释义',
                    ref_standard VARCHAR(60) COMMENT '转码参考标准编号',
                    ref_code VARCHAR(120) COMMENT '转码参考标准的码值',
                    evidence VARCHAR(500) NOT NULL COMMENT '核验依据或来源字典'
                ) DISTRIBUTED BY ('ods_table') COMMENT='ODS字段级枚举含义与来源依据'
            """)
        finally:
            cur.close()
    finally:
        conn.close()
    actual = db.fetch_all("SELECT column_name FROM information_schema.columns WHERE table_schema='dim' "
                          "AND table_name='dim_ods_field_enum' ORDER BY ordinal_position")
    if tuple(row[0].lower() for row in actual) != expected:
        raise RuntimeError("ODS 字段枚举表结构与当前版本不一致")


def ensure_all_tables():
    ensure_table()
    ensure_ods_table()


if __name__ == "__main__":
    ensure_all_tables()
