# -*- coding: utf-8 -*-
"""统一维度注册与管理中心 (Unified Dimension Registry).

定位:
  - 作为全平台唯一的维度命名真源（对齐《指标维度统一规划规范 v1.3》八大域），
    同时驱动「指标查询」「指标信息」「维度管理」与「可视化指标逻辑编译器」。
  - 持久化于本地 `data/governance.db` 的 `dim_registry` 表；
    支持将编码类维度一键绑定至生产标准码表并受控同步 `dim.dim_dws_standard_map`。
  - 自动交叉盘点：注册字典 × `meta_metrics.valid_dim` × DSMP 加工 SQL × `dim_dws_standard_map`，
    实时检出未注册键、废弃别名违规与未落标维度。
"""
from __future__ import annotations

import json
import logging
import re
import threading
from datetime import datetime
from typing import Any, Optional

from . import db, dim_codes, gov_store, query

logger = logging.getLogger(__name__)

DIM_DOMAINS: tuple[str, ...] = (
    "客户与组织",
    "币种",
    "业务与产品分类",
    "优惠贷款与定价",
    "期限与到期日",
    "金融机构与票据方",
    "风险状态与标志",
    "契约凭证与市场行情",
)

ALLOWED_DATA_TYPES: tuple[str, ...] = ("CODE", "VARCHAR", "DATE", "NUMERIC", "FLAG")
ALLOWED_STATUSES: tuple[str, ...] = ("active", "compat", "deprecated")

_CANONICAL_KEY_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_RESERVED_KEYS = frozenset({
    "DATA_DT", "METRIC_CODE", "METRIC_NAME", "VAL", "DIM", "ETL_DATE", "NULL", "RAW_DIM",
})

_seed_lock = threading.RLock()
_seeded_db_path: Optional[str] = None

# 对齐《指标维度统一规划规范 v1.3》八大域标准维度全量种子（覆盖全部 176 生产脚本与 Batch 1~12）
# tuple: (dim_key, dim_name, domain, data_type, standard_no, allowed_values, aliases, source_hint, is_core, status, replace_key, description)
SEED_DIMENSIONS: tuple[tuple[Any, ...], ...] = (
    # 1. 客户与组织
    ("CUST_ID", "客户编码", "客户与组织", "VARCHAR", "", "对齐 dwd_clt_sng_corp_bsc_stas.CUST_ID", ["cust_id"], "dwd.dwd_clt_sng_corp_bsc_stas.CUST_ID", 1, "active", "", "集团成员单位/外部交易对手客户唯一标识"),
    ("UNIT_2ND", "二级单位", "客户与组织", "VARCHAR", "", "集团标准二级单位简称（全集团汇总用 全集团）", ["unit_2nd"], "dwd.dwd_clt_sng_corp_bsc_stas.UNIT_2ND", 1, "active", "", "成员单位所属集团二级单位归口"),
    ("UNIT_NAME", "往来单位名称", "客户与组织", "VARCHAR", "", "成员单位或交易对手标准名称", ["PAYUNITNAME", "RECEIVINGUNITNAME"], "dwd.dwd_clt_sng_corp_bsc_stas.CUST_NAME", 1, "active", "", "业务往来单位/成员单位全称（Batch 7 收敛原收付款单位别名）"),
    ("ORG_ID", "机构编码", "客户与组织", "VARCHAR", "", "财司/分支机构编码", [], "dwd.dwd_org_info.ORG_ID", 0, "active", "", "财务公司内部核算或管理机构编码"),
    ("OPENUNITCODE", "开户单位编码", "客户与组织", "VARCHAR", "", "司库账户开户单位编码（Task 4 保护域）", [], "dwd.dwd_sts_tms_clt_bnk_acct.OPENUNITCODE", 0, "active", "", "司库银行账户归属开户单位编码"),
    ("CUST_KIND", "客户类型", "客户与组织", "CODE", "", "集团内/集团外/贴现人分类", [], "dwd.dwd_clt_sng_corp_bsc_stas.CUST_KIND", 0, "active", "", "客户内外属性及业务角色分类"),
    ("PTY_TYPE", "交易主体类型", "客户与组织", "CODE", "", "跨境/结售汇交易主体类型", [], "dwd.dwd_trd_fxs.PTY_TYPE", 0, "active", "", "外汇及跨境业务交易主体类别"),
    ("USCC", "统一社会信用代码", "客户与组织", "VARCHAR", "", "18 位统一社会信用代码（久其财报等外部报送）", [], "dwd.dwd_clt_sng_corp_bsc_stas.USCC", 0, "active", "", "成员单位/企业 18 位统一社会信用代码（Batch 11 新增）"),
    # 2. 币种
    ("CURR_CD", "币种", "币种", "CODE", "", "ISO 3 位币种代码：CNY/USD/EUR/HKD 等", ["CURRENCY", "CRNCY_CODE", "CRNCYCODE"], "dim.dim_exch_rate.CURR_CD", 1, "active", "", "全中台唯一标准币种维度（Batch 7 归并 CURRENCY/CRNCY_CODE）"),
    ("BASE_CURRENCY", "基准币种", "币种", "CODE", "", "CNY/USD/EUR/JPY 等", [], "dwd.dwd_mkt_fx_rate.BASE_CURRENCY", 0, "active", "", "外汇牌价指标基准币种"),
    ("QUOTE_CURRENCY", "报价币种", "币种", "CODE", "", "CNY/USD 等", [], "dwd.dwd_mkt_fx_rate.QUOTE_CURRENCY", 0, "active", "", "外汇牌价指标标价币种"),
    ("CRNCYCODE", "币种代码(司库存量)", "币种", "CODE", "", "Task 4 司库账户存量兼容，新指标禁用", [], "", 0, "compat", "CURR_CD", "历史司库账户脚本遗留别名（Task 4 保护范围），新指标统一用 CURR_CD"),
    # 3. 业务与产品分类
    ("LOAN_BIZ_CLASS", "贷款业务大类", "业务与产品分类", "CODE", "", "LN_ZY/LN_SDL/LN_WD/ICF_FL/ICF_BLN/LN_OTH 或 自营贷款/委托贷款", [], "dwd.dwd_agr_crd_loan.LOAN_BIZ_CLASS", 1, "active", "", "信贷核心业务大类切片"),
    ("LOAN_BIZ_SUB_CLASS", "贷款业务子类", "业务与产品分类", "CODE", "", "流动资金贷款/固定资产贷款/银团贷款等", [], "dwd.dwd_agr_crd_loan.LOAN_BIZ_SUB_CLASS", 0, "active", "", "信贷产品二级细类"),
    ("DPST_TYPE", "存款类型", "业务与产品分类", "CODE", "", "01/03/05/08/0301 等协议类型代码", [], "dwd.dwd_agr_dep.AGMT_TYPE", 1, "active", "", "存款协议业务类型代码"),
    ("DPST_NAME", "存款品种", "业务与产品分类", "VARCHAR", "", "定期存款/通知存款/保证金存款/归集账户存款/协定存款等", [], "dwd.dwd_agr_dep.PROD_NAME", 1, "active", "", "存款大类中文品种名"),
    ("DPST_SUB_NAME", "存款细类", "业务与产品分类", "VARCHAR", "", "存款子产品中文名称", [], "dwd.dwd_agr_dep.PROD_NAME", 0, "active", "", "存款细分产品名"),
    ("BILL_TYPE", "票据类型", "业务与产品分类", "CODE", "", "N00 银票 / N01 商票 / DT01 财票等", [], "dwd.dwd_sts_tms_bill_pybl.BILLKIND", 1, "active", "", "商业汇票/银行承兑汇票/财司承兑票据分类"),
    ("GUART_TYPE", "保函/担保类型", "业务与产品分类", "CODE", "", "信用/保证/抵押/质押及保函种类", ["GUAT_TYPE"], "dwd.dwd_agr_crd_guart.GUART_TYPE", 1, "active", "", "保函与外部担保分类（Batch 7 统一修正 GUAT_TYPE）"),
    ("GUART_MODE", "贷款担保方式", "业务与产品分类", "CODE", "", "信用/质押/抵押/保证", [], "dwd.dwd_agr_crd_loan.GUART_MODE", 0, "active", "", "信贷合同担保方式"),
    ("CRDT_GRTN_VART", "保函品种", "业务与产品分类", "CODE", "", "履约保函/投标保函/预付款保函等", [], "dwd.dwd_agr_crd_guart.CRDT_GRTN_VART", 0, "active", "", "非融资/融资性保函具体品种"),
    ("INS_TYPE_CA", "保险大类", "业务与产品分类", "VARCHAR", "", "财产险/车险/人身险/专项工程险等", [], "dwd.dwd_sts_tms_ins.INS_TYPE_CA", 1, "active", "", "司库保险一级大类"),
    ("SUB_INS_TYPE", "子险种编码", "业务与产品分类", "CODE", "", "保险细类编码", [], "dwd.dwd_sts_tms_ins.SUB_INS_TYPE", 0, "active", "", "司库保险细分险种编码"),
    ("SUB_INS_TYPE_NAME", "子险种名称", "业务与产品分类", "VARCHAR", "", "细类险种中文名（Batch 9 扩维消除 ODS 关联）", [], "dwd.dwd_sts_tms_ins.SUB_INS_TYPE_NAME", 0, "active", "", "保险细分险种中文名称"),
    ("INV_TYPE", "投资类型", "业务与产品分类", "VARCHAR", "", "债券/基金/资管/同业存单等（Batch 9 新增）", [], "dwd.dwd_inv_pos.INV_TYPE", 1, "active", "", "同业与有价证券投资大类"),
    ("BOND_TYPE", "债券种类", "业务与产品分类", "VARCHAR", "", "国债/企业债/金融债/证金债等（Batch 9 新增）", [], "dwd.dwd_inv_pos.BOND_TYPE", 0, "active", "", "债券持仓细类"),
    ("BIZ_MODULE", "业务板块", "业务与产品分类", "VARCHAR", "", "经营预算与资金运作核心板块（Batch 9/11）", [], "dim.dim_budget_exec_item.BIZ_MODULE", 1, "active", "", "预算执行与经营分析一级板块"),
    ("BIZ_TYPE", "业务/汇总类型", "业务与产品分类", "VARCHAR", "", "汇总层级或投资业务大类", [], "dim.dim_budget_exec_item.BIZ_TYPE", 0, "active", "", "预算执行汇总层级或同业业务类型"),
    ("DETAIL_CAT", "明细分类", "业务与产品分类", "VARCHAR", "", "经营预算与收益明细项", [], "dim.dim_budget_exec_item.DETAIL_CAT", 0, "active", "", "预算执行与收益细分项"),
    ("PERIOD_FLAG", "期别标志", "业务与产品分类", "CODE", "", "CY(本年) / LY(上年同期)", [], "", 1, "active", "", "同比/期别宽维切片标志"),
    ("BUY_SELL_FLAG", "外汇买卖方向", "业务与产品分类", "CODE", "", "结汇/售汇/买入/卖出", [], "dwd.dwd_trd_fxs.BUY_SELL_FLAG", 0, "active", "", "外汇结售汇方向（Batch 9 新增）"),
    ("TRAD_TYPE", "交易类型", "业务与产品分类", "CODE", "", "外汇/跨境业务交易类型", [], "dwd.dwd_trd_fxs.TRAD_TYPE", 0, "active", "", "外汇业务具体交易方式"),
    ("PROJ_CLASS", "项目一级分类", "业务与产品分类", "VARCHAR", "", "外汇收支项目一级大类（经常项目/资本项目）", [], "dwd.dwd_trd_fxs.PROJ_CLASS", 0, "active", "", "外汇与跨境收支国际收支一级分类"),
    ("PROJ_SUB", "项目二级分类", "业务与产品分类", "VARCHAR", "", "外汇收支项目二级细类", [], "dwd.dwd_trd_fxs.PROJ_SUB", 0, "active", "", "外汇与跨境收支国际收支二级细类"),
    ("CASH_BIZ_TYPE", "现金业务方向", "业务与产品分类", "VARCHAR", "", "现金收取/现金存现/现金提现/现金支付", [], "", 1, "active", "", "司库现金流向四分类（Batch 7 合并原 4 个拆分指标）"),
    ("BANK_TYPE", "银行机构类别", "业务与产品分类", "VARCHAR", "", "商业银行/政策性银行", [], "", 1, "active", "", "外部授信与融资银行类别（Batch 7 合并原 2 个拆分指标）"),
    ("VCHR_ENTRY_SUMR", "凭证分录摘要", "业务与产品分类", "VARCHAR", "", "凭证摘要或空串", [], "dwd.dwd_trad_oth_vchr_entry.VCHR_ENTRY_SUMR", 0, "active", "", "存款计提利息脚本输出的凭证分录摘要，历史部分日期无此键"),
    ("SUBJ_ID", "会计科目编号", "业务与产品分类", "VARCHAR", "", "对齐 dwd.dwd_fin_subj_info.SUBJ_ID", [], "dwd.dwd_fin_subj_bal.SUBJ_ID", 1, "active", "", "总账会计科目编码"),
    ("SUBJ_NAME", "会计科目名称", "业务与产品分类", "VARCHAR", "", "会计科目中文名称", [], "dwd.dwd_fin_subj_info.SUBJ_NAME", 0, "active", "", "总账会计科目名称"),
    ("SUBJ_TYPE", "会计科目类型", "业务与产品分类", "CODE", "", "资产/负债/权益/损益", [], "dwd.dwd_fin_subj_info.SUBJ_TYPE", 0, "active", "", "会计科目大类属性"),
    ("IB_FIN_PROJ_TYPE", "带息负债项目类型", "业务与产品分类", "VARCHAR", "", "财务自营贷款/商业银行贷款/债券/融资租赁等", [], "dwd.dwd_sts_tms_ib_fin.IB_FIN_PROJ_TYPE", 0, "active", "", "集团带息负债融资渠道分类"),
    ("IB_FIN_PROJ", "带息负债项目名称", "业务与产品分类", "VARCHAR", "", "具体融资项目名称", [], "dwd.dwd_sts_tms_ib_fin.IB_FIN_PROJ", 0, "active", "", "集团带息负债具体项目"),
    ("CAP_SRC", "资金来源", "业务与产品分类", "CODE", "", "委托贷款资金来源编码", [], "dwd.dwd_agr_crd_cmt_loan.CAP_SRC", 0, "active", "", "委贷/信贷业务资金来源属性"),
    ("CERT_TYPE", "询证函类型", "业务与产品分类", "CODE", "", "银行询证函业务类型", [], "dwd.dwd_trd_cert.CERT_TYPE", 0, "active", "", "询证函类别"),
    ("JQR_ITEM", "久其财报项目编码", "业务与产品分类", "CODE", "", "0000000001(货币资金)/02(现金)/03(银行存款)/04(人民币)/05(外币)", [], "ods.ods_jqr_metric_val.METRIC_CODE", 0, "active", "", "久其月报/年报货币资金项目维度（Batch 11 新增）"),
    ("TYPE_SEQ", "品种排序分类", "业务与产品分类", "VARCHAR", "", "月新增存款成本率品种序号分类", [], "", 0, "active", "", "月新增存款加权平均成本率展示品种分组"),
    # 4. 优惠贷款与定价
    ("PRFRNC_LOAN_FLAG", "优惠贷款标志", "优惠贷款与定价", "FLAG", "", "Y / N / ALL", ["PRFRNCE_LOAN_FLAG"], "dwd.dwd_agr_crd_loan.PRFRNC_LOAN_FLAG", 1, "active", "", "是否属于集团专项优惠贷款（Batch 7 统一）"),
    ("PRFRNC_LOAN_PROD_TYPE", "优惠贷款产品类型", "优惠贷款与定价", "CODE", "", "优惠贷款产品分类编码", ["PRFRNCE_LOAN_PROD_TYPE"], "dwd.dwd_agr_crd_loan.PRFRNC_LOAN_PROD_TYPE", 0, "active", "", "优惠贷款专项产品编码"),
    ("PRFRNC_LOAN_PROD_TYPE_NAME", "优惠贷款产品名称", "优惠贷款与定价", "VARCHAR", "", "优惠贷款产品中文名称", [], "dwd.dwd_agr_crd_loan.PRFRNC_LOAN_PROD_TYPE_NAME", 0, "compat", "PRFRNC_LOAN_PROD_TYPE", "存量兼容维度，新指标优先用 PRFRNC_LOAN_PROD_TYPE"),
    ("PRFRNC_LOAN_LINE", "优惠贷款条线", "优惠贷款与定价", "VARCHAR", "", "专项优惠贷款管理条线", [], "dwd.dwd_agr_crd_loan.PRFRNC_LOAN_LINE", 0, "active", "", "优惠贷款业务条线"),
    ("PRFRNC_LOAN_YR", "优惠贷款年度", "优惠贷款与定价", "VARCHAR", "", "YYYY 年度", [], "dwd.dwd_agr_crd_loan.PRFRNC_LOAN_YR", 0, "active", "", "优惠贷款额度所属年度"),
    ("LOAN_RATE", "贷款利率", "优惠贷款与定价", "NUMERIC", "", "执行年化利率(%)", [], "dwd.dwd_sts_crd_loan_prom_note.LOAN_RATE", 0, "active", "", "借据/合同执行利率"),
    ("RATE", "通用利率", "优惠贷款与定价", "NUMERIC", "", "数值型年化利率(%)", [], "", 0, "active", "", "融资/存款通用利率切片"),
    ("RATE_TYPE", "利率品种", "优惠贷款与定价", "VARCHAR", "", "LPR/SHIBOR/国债收益率等", [], "dwd.dwd_mkt_rate.RATE_TYPE", 0, "active", "", "市场基准利率类型"),
    ("PRICE_STRUCT", "定价结构", "优惠贷款与定价", "CODE", "", "固定利率/浮动利率(LPR加减点)", [], "dwd.dwd_agr_crd_loan.PRICE_STRUCT", 0, "active", "", "贷款定价方式"),
    # 5. 期限与到期日
    ("DUE_DT", "到期日期", "期限与到期日", "DATE", "", "YYYY-MM-DD", ["DUEDATE"], "dwd.dwd_sts_crd_loan_prom_note.DUE_DT", 1, "active", "", "合同/借据/票据/债券到期日（Batch 7 归并 DUEDATE）"),
    ("TLMT_TYPE", "期限类型", "期限与到期日", "CODE", "", "短期(<=1Y)/中长期(>1Y)", ["TLM_TYPE"], "dwd.dwd_agr_crd_loan.TLMT_TYPE", 1, "active", "", "业务期限分类"),
    ("TERM_SEGMENT", "期限分段", "期限与到期日", "VARCHAR", "", "利率或到期期限区间段", [], "", 0, "active", "", "期限分布区间标签"),
    ("TLMT", "期限档次(存量)", "期限与到期日", "VARCHAR", "", "ST-DPT-01-0002-B 存量兼容", [], "", 0, "compat", "TLMT_TYPE", "银行贷款存量期限档次，新指标优先用 TLMT_TYPE/TERM_SEGMENT"),
    # 6. 金融机构与票据方
    ("BANK_HEAD_OFFICE", "银行总行名称", "金融机构与票据方", "VARCHAR", "", "标准化总行中文全称", [], "dwd.dwd_sts_tms_clt_bnk_acct.BANK_HEAD_OFFICE", 1, "active", "", "合作银行总行统一名称"),
    ("BANK_NAME", "开户银行全称", "金融机构与票据方", "VARCHAR", "", "财司开户行/国内主账户具体支行全称（Batch 11 新增）", [], "dwd.dwd_sts_dep_bnk_acct.BANK_NAME", 0, "active", "", "具体开户银行网点全称"),
    ("ACCT_NO", "银行账号", "金融机构与票据方", "VARCHAR", "", "财司国内主账户/专用账户账号（Batch 11 新增）", [], "dwd.dwd_sts_dep_bnk_acct.ACCT_NO", 0, "active", "", "银行账户物理账号"),
    ("FINAC_INSTN", "金融机构分类", "金融机构与票据方", "VARCHAR", "", "财务公司/商业银行/政策性银行/非银机构", [], "", 1, "active", "", "合作或融出金融机构类别"),
    ("INST_NAME", "发行/交易机构", "金融机构与票据方", "VARCHAR", "", "债券发行方或同业对手机构标准名称（Batch 9 新增）", [], "dwd.dwd_inv_pos.INST_NAME", 0, "active", "", "同业投资及发行主体名称"),
    ("DESP_FIN_STKT", "存放金融机构类型", "金融机构与票据方", "CODE", "", "商业银行/政策性银行/其他金融机构", [], "", 0, "active", "", "银行贷款/存放对手金融机构类别"),
    ("INS_COMP", "承保保险公司", "金融机构与票据方", "VARCHAR", "", "标准化保险公司名称", [], "dwd.dwd_sts_tms_ins.INS_COMP", 0, "active", "", "司库保单承保保险公司"),
    ("DRAWERNAME", "出票人名称", "金融机构与票据方", "VARCHAR", "", "票据出票单位名称", [], "dwd.dwd_sts_tms_bill_pybl.DRAWERNAME", 0, "active", "", "应付/应收票据出票人"),
    ("BEARERNAME", "持票人名称", "金融机构与票据方", "VARCHAR", "", "票据持票单位名称", [], "dwd.dwd_sts_tms_bill_rcvb.BEARERNAME", 0, "active", "", "应收票据持票人"),
    # 7. 风险状态与标志
    ("RISK_DOMAIN", "风险域", "风险状态与标志", "VARCHAR", "", "现金监测/票据风险/账户风险/资金支付等", [], "", 1, "active", "", "司库风险监测一级风险域"),
    ("RISK_RULE", "监测规则", "风险状态与标志", "VARCHAR", "", "大额提现监测/异常用途现金业务/逾期票据风险等", [], "", 1, "active", "", "司库风险监测具体预警规则"),
    ("CONFIRM_FLAG", "疑似确认标志", "风险状态与标志", "VARCHAR", "", "确认 / 疑似", [], "", 1, "active", "", "风险预警研判确认状态"),
    ("LIST_TYPE", "风险名单类别", "风险状态与标志", "VARCHAR", "", "黑名单（支付拦截）/ 灰名单（提级管控）（Batch 9 新增）", [], "ods.ods_tms_bfcntrptiesblacklist.RISKCOUNTERPARTYTYPE", 0, "active", "", "安检通道客商黑灰名单类别"),
    ("DATA_SRC", "名录来源", "风险状态与标志", "VARCHAR", "", "国资委/税务局/集团质技部等（Batch 9 新增）", [], "ods.ods_tms_bfcntrptiesblacklist.DATASRC", 0, "active", "", "风险名单权威数据来源"),
    ("ACTIVE_FLAG", "名单有效状态", "风险状态与标志", "VARCHAR", "", "有效 / 停用 / 累计（Batch 9 新增）", [], "", 0, "active", "", "风险名单生效状态切片"),
    ("CRDT_RATN", "客户信用评级", "风险状态与标志", "CODE", "", "AAA/AA/A/BBB/BB/B（Batch 9 新增）", [], "dwd.dwd_clt_crdt_ratn.CRDT_RATN", 0, "active", "", "内部/外部信用评级大档"),
    ("FIVE_LVL", "贷款五级分类", "风险状态与标志", "CODE", "", "正常/关注/次级/可疑/损失", [], "dwd.dwd_sts_crd_loan_prom_note.FIVE_LVL", 1, "active", "", "信贷资产风险五级分类"),
    ("DOM_OVS_FLAG", "境内外标志", "风险状态与标志", "CODE", "", "境内 / 境外", [], "", 1, "active", "", "境内与境外业务区分标志"),
    ("INTNL_FLAG", "集团内外标志", "风险状态与标志", "CODE", "", "集团内 / 集团外", [], "", 0, "active", "", "集团内外部融资或交易标志"),
    ("ACCT_STS", "账户状态", "风险状态与标志", "CODE", "", "正常/冻结/久悬/销户", [], "dwd.dwd_sts_tms_clt_bnk_acct.ACCT_STS", 0, "active", "", "银行/内部账户生命周期状态"),
    ("OFST_WIPE_FLAG", "核销/冲销标志", "风险状态与标志", "FLAG", "", "Y/N 或 0/1", [], "", 0, "active", "", "贷款核销或账务冲销标志"),
    ("TRAD_STS", "交易状态", "风险状态与标志", "CODE", "", "成功/失败/在途", [], "", 0, "active", "", "交易流水执行状态"),
    ("CEN_CAP_ACCT_FLAG", "资金集中账户标志", "风险状态与标志", "FLAG", "", "是否纳入资金集中归集账户", [], "dwd.dwd_sts_tms_clt_bnk_acct.CEN_CAP_ACCT_FLAG", 0, "active", "", "司库资金集中口径标识"),
    ("DIRECT_FLAG", "银企直联标志", "风险状态与标志", "FLAG", "", "是否开通银企直联", [], "dwd.dwd_sts_tms_clt_bnk_acct.DIRECT_FLAG", 0, "active", "", "司库账户直联状态"),
    ("BNK_ACCT_FLAG", "银行账户标志", "风险状态与标志", "FLAG", "", "银行实体账户标识", [], "dwd.dwd_sts_tms_clt_bnk_acct.BNK_ACCT_FLAG", 0, "active", "", "司库实体银行账户标志"),
    ("ATT_VALUE1", "账户扩展属性1(存量)", "风险状态与标志", "VARCHAR", "", "Task 4 司库账户存量扩展属性", [], "", 0, "compat", "", "司库账户存量自定义属性（Task 4 保护范围）"),
    # 8. 契约凭证与市场行情
    ("BIZ_ID", "业务编号", "契约凭证与市场行情", "VARCHAR", "", "业务流水或协议主键", [], "", 0, "active", "", "细粒度下钻业务编号"),
    ("BIZ_NO", "业务流水号(存量)", "契约凭证与市场行情", "VARCHAR", "", "FC-CRD-05-0056-B 含风控依赖保留", [], "", 0, "compat", "BIZ_ID", "保函存量风控依赖键，新指标用 BIZ_ID"),
    ("CNTR_NO", "合同编号", "契约凭证与市场行情", "VARCHAR", "", "业务合同号", [], "", 0, "active", "", "授信/保函/贴现合同唯一编号"),
    ("LOAN_AGMT_ID", "贷款协议号", "契约凭证与市场行情", "VARCHAR", "", "信贷协议主键", [], "dwd.dwd_agr_crd_loan.LOAN_AGMT_ID", 0, "active", "", "贷款协议唯一标识"),
    ("DPST_AGMT_ID", "存款协议号", "契约凭证与市场行情", "VARCHAR", "", "存款协议/子账号主键", [], "dwd.dwd_agr_dep.DPST_AGMT_ID", 0, "active", "", "存款协议或分户号标识"),
    ("PROM_NOTE_NO", "借据编号", "契约凭证与市场行情", "VARCHAR", "", "单笔放款借据号", [], "dwd.dwd_sts_crd_loan_prom_note.PROM_NOTE_NO", 0, "active", "", "贷款放款借据唯一编号"),
    ("INDEX_CODE", "股票指数代码", "契约凭证与市场行情", "VARCHAR", "", "000001.SH/399001.SZ 等", [], "dwd.dwd_mkt_index.INDEX_CODE", 0, "active", "", "外部市场股指代码"),
    ("INDEX_NAME", "股票指数名称", "契约凭证与市场行情", "VARCHAR", "", "上证指数/深证成指/沪深300 等", [], "dwd.dwd_mkt_index.INDEX_NAME", 0, "active", "", "外部市场股指中文名"),
    ("STOCK_CODE", "集团关联股票代码", "契约凭证与市场行情", "VARCHAR", "", "上市公司证券代码", [], "dwd.dwd_mkt_stock.STOCK_CODE", 0, "active", "", "集团上市公司证券代码"),
    ("STOCK_NAME", "集团关联股票名称", "契约凭证与市场行情", "VARCHAR", "", "集团上市公司证券简称", [], "dwd.dwd_mkt_stock.STOCK_NAME", 0, "active", "", "集团上市公司证券名称"),
    ("COMMODITY_CODE", "大宗商品代码", "契约凭证与市场行情", "VARCHAR", "", "大宗商品行情品种代码", [], "dwd.dwd_mkt_commodity.COMMODITY_CODE", 0, "active", "", "外部大宗商品代码"),
    ("COMMODITY_NAME", "大宗商品名称", "契约凭证与市场行情", "VARCHAR", "", "黄金/原油/铜/铝等", [], "dwd.dwd_mkt_commodity.COMMODITY_NAME", 0, "active", "", "外部大宗商品名称"),
    ("COMMODITY_TYPE", "大宗商品分类", "契约凭证与市场行情", "VARCHAR", "", "贵金属/能源/有色金属等", [], "dwd.dwd_mkt_commodity.COMMODITY_TYPE", 0, "active", "", "外部大宗商品大类"),
    ("PERIOD", "市场利率期限", "契约凭证与市场行情", "VARCHAR", "", "O/N, 1W, 1M, 3M, 1Y, 5Y, 10Y 等", [], "dwd.dwd_mkt_rate.PERIOD", 0, "active", "", "市场利率与国债收益率曲线期限点"),
    ("BENCH_INDEX", "同业对标指标项", "契约凭证与市场行情", "VARCHAR", "", "资产总额/负债总额/利润总额/不良率等对标指标项", ["PEER_METRIC"], "", 0, "active", "", "司库/财务公司同业对标具体财务与经营指标项"),
    ("PEER_ORG", "对标同业机构", "金融机构与票据方", "VARCHAR", "", "标杆央企财司 A/B/C 等同业对标机构", [], "", 0, "active", "", "财务公司同业对标参考机构名称"),
    ("OR_TYPE", "收付方向", "业务与产品分类", "CODE", "", "收款 / 付款（司库资金结算方向）", [], "dwd.dwd_trd_tms_clt_bnk_acct.OR_TYPE", 0, "active", "", "司库账户资金交易收付方向"),
    ("SETL_BIZ_TYPE", "结算业务类型", "业务与产品分类", "VARCHAR", "", "内部结算/外部结算/其他", [], "dwd.dwd_trd_tms_clt_bnk_acct.SETL_BIZ_TYPE", 0, "active", "", "司库资金结算业务分类"),
    ("SETL_PATH", "结算路径", "业务与产品分类", "VARCHAR", "", "财司结算/银企直联/网银等", [], "dwd.dwd_trd_tms_clt_bnk_acct.SETL_PATH", 0, "active", "", "司库资金结算通道路径"),
    ("PAYABLE_FLAG", "可支付口径标志", "风险状态与标志", "FLAG", "", "可支付 / 不可支付", [], "", 0, "active", "", "司库集中支付账户可支付口径标识"),
    ("STAT_SCOPE", "统计口径", "业务与产品分类", "VARCHAR", "", "YTD(年累计) / MTD(月累计) 等", [], "dws.dws_metric_val_st.DIM(STAT_SCOPE)", 0, "active", "", "大额资金计划等指标的统计时间口径"),
    ("AMT_BUCKET", "金额档位", "业务与产品分类", "VARCHAR", "", "500万~1000万 / 5000万~1亿 / 1亿+ 等", [], "dws.dws_metric_val_st.DIM(AMT_BUCKET)", 0, "active", "", "大额资金计划金额档位分布"),
    ("RATIO_BUCKET", "占比档位", "业务与产品分类", "VARCHAR", "", "1%~3% / 5%~10% / 10%+ 等", [], "dws.dws_metric_val_st.DIM(RATIO_BUCKET)", 0, "active", "", "大额资金计划占比档位分布"),
    ("ORD", "档位排序", "业务与产品分类", "NUMERIC", "", "档位展示顺序（如 2/3/4/5/6）", [], "dws.dws_metric_val_st.DIM(ORD)", 0, "active", "", "金额/占比档位分布排序序号"),
    ("METRIC", "档位指标类型", "业务与产品分类", "CODE", "", "AMT 等档位对应指标类型", [], "dws.dws_metric_val_st.DIM(METRIC)", 0, "active", "", "大额资金计划档位分布内的指标类型标识"),
    ("REPORT_DT", "报告日期", "期限与到期日", "DATE", "", "YYYY-MM-DD（报告期截止日）", [], "dws.dws_metric_val_st.DIM(REPORT_DT)", 0, "active", "", "成员单位交易监测等指标的报告期日期"),
)


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# 19 项经实库取值核验的标准码表绑定（对齐 dim.dim_dw_standard_code 与 dim.dim_dws_standard_map）
VERIFIED_STANDARD_MAP: dict[str, str] = {
    "ACCT_STS": "DM0212",
    "BILL_TYPE": "DM0197",
    "BUY_SELL_FLAG": "JDS.SHARED.MMBZ",
    "CAP_SRC": "DM0188",
    "CERT_TYPE": "DM0193",
    "CRDT_GRTN_VART": "DM0027",
    "CRDT_RATN": "FTMS.CR_GRADE_LEVEL_CONF",
    "CRNCYCODE": "DM0029",
    "CURR_CD": "DM0029",
    "FIVE_LVL": "DM0076",
    "GUART_MODE": "DM0012",
    "GUART_TYPE": "DM0019",
    "INS_TYPE_CA": "FTMS.STD1247",
    "LOAN_BIZ_CLASS": "DM0007",
    "LOAN_BIZ_SUB_CLASS": "DM0180",
    "PRFRNC_LOAN_FLAG": "DM0001",
    "RATE_TYPE": "DM0041",
    "TLMT_TYPE": "DM0125",
    "TRAD_STS": "DM0022",
}


def ensure_seeded() -> None:
    """幂等初始化统一维度注册表，回填经核验的标准码表绑定，并将中文名称同步至全平台查询引擎。"""
    global _seeded_db_path
    cur_path = str(gov_store.db_path())
    with _seed_lock:
        if _seeded_db_path == cur_path:
            return
        gov_store.ensure_initialized()
        existing = {
            str(r["dim_key"]).upper(): str(r.get("standard_no") or "").strip().upper()
            for r in gov_store.query_all("SELECT dim_key, standard_no FROM dim_registry")
        }
        now = _now()
        to_insert = []
        to_backfill_std = []
        for row in SEED_DIMENSIONS:
            (dk, name, dom, dtype, std_no, allowed, aliases, hint, is_core, st, rep, desc) = row
            dku = dk.upper()
            eff_std = VERIFIED_STANDARD_MAP.get(dku) or str(std_no or "").strip().upper()
            if dku not in existing:
                to_insert.append((
                    dku, name, dom, dtype, eff_std, allowed,
                    json.dumps(aliases, ensure_ascii=False), hint,
                    int(is_core), st, rep.upper(), desc, "中台标准治理", now,
                ))
            elif eff_std and not existing[dku]:
                to_backfill_std.append((eff_std, now, dku))
        if to_insert or to_backfill_std:
            conn = gov_store._connect()
            try:
                if to_insert:
                    conn.executemany(
                        """INSERT OR IGNORE INTO dim_registry (
                            dim_key, dim_name, domain, data_type, standard_no, allowed_values,
                            aliases_json, source_hint, is_core, status, replace_key, description, owner, updated_at
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        to_insert,
                    )
                if to_backfill_std:
                    conn.executemany(
                        "UPDATE dim_registry SET standard_no = ?, updated_at = ? WHERE dim_key = ? AND COALESCE(standard_no, '') = ''",
                        to_backfill_std,
                    )
                conn.commit()
            finally:
                conn.close()
        _sync_runtime_labels()
        _seeded_db_path = cur_path


def _sync_runtime_labels() -> None:
    rows = gov_store.query_all("SELECT dim_key, dim_name FROM dim_registry")
    query.set_runtime_dim_labels({str(r["dim_key"]).lower(): str(r["dim_name"]) for r in rows})


def reset_cache() -> None:
    global _seeded_db_path
    with _seed_lock:
        _seeded_db_path = None


def _parse_aliases(raw: Any) -> list[str]:
    if isinstance(raw, list):
        items = raw
    elif isinstance(raw, str):
        s = raw.strip()
        if s.startswith("["):
            try:
                parsed = json.loads(s)
                items = parsed if isinstance(parsed, list) else []
            except Exception:
                items = [x for x in re.split(r"[,，;\s]+", s) if x]
        else:
            items = [x for x in re.split(r"[,，;\s]+", s) if x]
    else:
        items = []
    out: list[str] = []
    for x in items:
        v = str(x).strip()
        if v and v not in out:
            out.append(v)
    return out


def _live_dws_std_map() -> tuple[dict[str, dict[str, str]], dict[str, str], bool]:
    """尝试读取生产 dim.dim_dws_standard_map 与标准码表名称；离线时优雅降级本地 governance.db。"""
    dws_map: dict[str, dict[str, str]] = {}
    std_names: dict[str, str] = {}
    live_ok = False
    try:
        snap = dim_codes.snapshot(refresh=False)
        for r in snap["records"].get("dws", []):
            k = str(r.get("dim") or "").strip().upper()
            if k:
                dws_map[k] = {
                    "dim": k,
                    "dim_name": str(r.get("dim_name") or ""),
                    "standard_no": str(r.get("standard_no") or "").strip().upper(),
                }
        for r in snap["records"].get("standard", []):
            no = str(r.get("standard_no") or "").strip().upper()
            if no and no not in std_names:
                std_names[no] = str(r.get("standard_name") or "")
        live_ok = True
    except Exception:
        for r in gov_store.query_all("SELECT no, name FROM std_codesets"):
            no = str(r.get("no") or "").strip().upper()
            if no:
                std_names[no] = str(r.get("name") or "")
    return dws_map, std_names, live_ok


def _collect_usage_maps() -> tuple[dict[str, list[dict[str, str]]], dict[str, list[str]]]:
    """统计每个维度键在有效指标 valid_dim 与 DSMP 加工脚本中的引用情况。"""
    by_metric: dict[str, list[dict[str, str]]] = {}
    for r in gov_store.query_all(
        "SELECT metric_code, metric_name, valid_dim, lvl1_type, lvl2_type "
        "FROM meta_metrics WHERE COALESCE(is_del, '0') <> '1'"
    ):
        vd = str(r.get("valid_dim") or "")
        if not vd:
            continue
        seen: set[str] = set()
        for tok in re.split(r"[,，;；、\s]+", vd):
            k = tok.strip().upper()
            if k and _CANONICAL_KEY_RE.match(k) and k not in seen:
                seen.add(k)
                by_metric.setdefault(k, []).append({
                    "metric_code": str(r["metric_code"]),
                    "metric_name": str(r.get("metric_name") or ""),
                    "domain": "/".join(x for x in (r.get("lvl1_type"), r.get("lvl2_type")) if x),
                })

    by_script: dict[str, list[str]] = {}
    for r in gov_store.query_all(
        "SELECT proc_name, parsed_json FROM metric_logic_scripts WHERE release_state = 1"
    ):
        try:
            parsed = json.loads(r.get("parsed_json") or "{}")
        except Exception:
            parsed = {}
        for dm in parsed.get("dim_mappings") or []:
            k = str(dm.get("dim_key") or "").strip().upper()
            if k:
                arr = by_script.setdefault(k, [])
                if r["proc_name"] not in arr:
                    arr.append(str(r["proc_name"]))
    return by_metric, by_script


def get_registry_index() -> dict[str, dict[str, Any]]:
    """供 metric_logic 解析/体检高速查询的维度注册索引（含别名反查表）。"""
    ensure_seeded()
    rows = gov_store.query_all("SELECT * FROM dim_registry ORDER BY dim_key")
    by_key: dict[str, dict[str, Any]] = {}
    alias_to_canon: dict[str, str] = {}
    for r in rows:
        dk = str(r["dim_key"]).upper()
        aliases = _parse_aliases(r.get("aliases_json"))
        item = {
            "dim_key": dk,
            "dim_name": str(r.get("dim_name") or dk),
            "domain": str(r.get("domain") or ""),
            "data_type": str(r.get("data_type") or "VARCHAR"),
            "standard_no": str(r.get("standard_no") or "").upper(),
            "allowed_values": str(r.get("allowed_values") or ""),
            "aliases": aliases,
            "source_hint": str(r.get("source_hint") or ""),
            "is_core": bool(r.get("is_core")),
            "status": str(r.get("status") or "active"),
            "replace_key": str(r.get("replace_key") or "").upper(),
            "description": str(r.get("description") or ""),
            "owner": str(r.get("owner") or ""),
            "updated_at": str(r.get("updated_at") or ""),
        }
        by_key[dk] = item
        for al in aliases:
            alu = al.upper()
            if alu != dk:
                alias_to_canon[alu] = dk
    return {"by_key": by_key, "alias_to_canon": alias_to_canon}


_live_dim_cache: tuple[float, dict[str, list[str]]] | None = None
_LIVE_DIM_TTL = 180.0


def scan_live_metric_dim_keys(refresh: bool = False) -> tuple[dict[str, list[str]], bool]:
    """扫描生产 dws.dws_metric_val 与 dws.dws_metric_val_st 的 dim JSON 字段，发现全部实库出现维度键。"""
    global _live_dim_cache
    import time
    now_t = time.monotonic()
    if not refresh and _live_dim_cache and (now_t - _live_dim_cache[0]) < _LIVE_DIM_TTL:
        return _live_dim_cache[1], True
    found: dict[str, set[str]] = {}
    any_ok = False
    for tbl in query.VAL_TABLES:
        try:
            rows = db.fetch_all(
                f"SELECT v.metric_code, MIN(v.dim), MAX(v.dim) "
                f"FROM {tbl} v "
                f"JOIN (SELECT metric_code, MAX(data_dt) AS mx FROM {tbl} GROUP BY metric_code) m "
                f"  ON v.metric_code = m.metric_code AND v.data_dt = m.mx "
                f"GROUP BY v.metric_code"
            )
            any_ok = True
        except Exception:
            continue
        for mc, d1, d2 in rows:
            mcu = str(db.norm_cell(mc) or "").strip().upper()
            for ds in (d1, d2):
                s = str(db.norm_cell(ds) or "").strip()
                if not s.startswith("{"):
                    continue
                try:
                    obj = json.loads(s)
                    if isinstance(obj, dict):
                        for k in obj.keys():
                            ku = str(k).strip().upper()
                            if ku and _CANONICAL_KEY_RE.match(ku) and ku not in _RESERVED_KEYS:
                                found.setdefault(ku, set()).add(mcu)
                        continue
                except Exception:
                    pass
                for m in re.finditer(r'"([A-Za-z_][A-Za-z0-9_]{0,63})"\s*:', s):
                    ku = m.group(1).upper()
                    if ku and _CANONICAL_KEY_RE.match(ku) and ku not in _RESERVED_KEYS:
                        found.setdefault(ku, set()).add(mcu)
    out = {k: sorted(v) for k, v in sorted(found.items())}
    if any_ok:
        _live_dim_cache = (now_t, out)
    return out, any_ok


def _sync_single_to_dim_dws(dim_key: str, dim_name: str, standard_no: str, operator: str = "platform") -> tuple[bool, str]:
    """将单个维度安全注册/更新至生产 DIM 层 dim.dim_dws_standard_map（含审计与回读校验）。"""
    dk = dim_key.strip().upper()
    dn = (dim_name or dk).strip()[:60]
    std = (standard_no or "").strip().upper() or None
    try:
        snap = dim_codes.snapshot(refresh=True)
        if std and std not in snap["standard"]:
            raise ValueError(f"标准编号 {std} 未在生产 dim.dim_dw_standard_code 中登记")
        existing = next(
            (r for r in snap["records"].get("dws", []) if str(r.get("dim") or "").strip().upper() == dk),
            None,
        )
        after_row = {"dim": dk, "dim_name": dn, "standard_no": std}
        if existing == after_row:
            return True, f"生产 dim.dim_dws_standard_map 已是最新 ({dk})"
        dim_codes.save_record("dws", existing, after_row)
        return True, f"已同步注册至生产 dim.dim_dws_standard_map ({dk} · {dn})"
    except ValueError as ve:
        if "未在生产" in str(ve):
            raise
        return False, f"生产 dim.dim_dws_standard_map 暂不可达，已保存本地注册库（{ve}）"
    except Exception as exc:
        return False, f"生产 dim.dim_dws_standard_map 暂不可达，已保存本地注册库（{exc}）"


def list_dimensions(
    domain: str = "all",
    status: str = "all",
    kw: str = "",
    only_unbound: bool = False,
    only_core: bool = False,
    dim_dws_state: str = "all",
    refresh: bool = False,
) -> dict[str, Any]:
    """查询统一维度注册清单（联动生产 dim.dim_dws_standard_map、实库 dim JSON 扫描、指标与 SQL 引用）。"""
    ensure_seeded()
    idx = get_registry_index()
    by_key = idx["by_key"]
    by_metric, by_script = _collect_usage_maps()
    if refresh:
        dim_codes.invalidate()
    dws_std_map, std_names, live_gbase = _live_dws_std_map()
    live_dim_keys, live_dim_ok = scan_live_metric_dim_keys(refresh=refresh)

    items: list[dict[str, Any]] = []
    domain_counts: dict[str, int] = {d: 0 for d in DIM_DOMAINS}
    kw_l = (kw or "").strip().lower()

    # 若生产 dim.dim_dws_standard_map 中存在手工登记的新维度但尚未在本地 dim_registry，也一并纳入展示
    all_reg_keys = set(by_key.keys()) | set(dws_std_map.keys())
    for dk in sorted(all_reg_keys):
        item = by_key.get(dk) or {
            "dim_key": dk,
            "dim_name": (dws_std_map.get(dk) or {}).get("dim_name") or dk,
            "domain": "业务与产品分类",
            "data_type": "CODE" if (dws_std_map.get(dk) or {}).get("standard_no") else "VARCHAR",
            "standard_no": (dws_std_map.get(dk) or {}).get("standard_no") or "",
            "allowed_values": "",
            "aliases": [],
            "source_hint": "",
            "is_core": False,
            "status": "active",
            "replace_key": "",
            "description": "从生产 dim.dim_dws_standard_map 自动同步发现",
            "owner": "生产DIM层",
            "updated_at": "",
        }
        dom = item["domain"]
        if dom in domain_counts:
            domain_counts[dom] += 1
        live_bind = dws_std_map.get(dk)
        in_dim_dws = live_bind is not None
        eff_std = (live_bind.get("standard_no") if live_bind else "") or item["standard_no"]
        metrics = by_metric.get(dk, [])
        scripts = by_script.get(dk, [])
        live_val_metrics = live_dim_keys.get(dk, [])
        row = {
            **item,
            "standard_no": eff_std,
            "standard_name": std_names.get(eff_std, ""),
            "in_dim_dws": in_dim_dws,
            "dim_dws_name": (live_bind.get("dim_name") or "") if live_bind else "",
            "gbase_synced": in_dim_dws,
            "metric_cnt": max(len(metrics), len(live_val_metrics)),
            "live_dim_metric_cnt": len(live_val_metrics),
            "script_cnt": len(scripts),
            "sample_metrics": metrics[:5],
        }
        if domain not in ("", "all") and dom != domain:
            continue
        if status not in ("", "all") and item["status"] != status:
            continue
        if only_unbound and eff_std:
            continue
        if only_core and not item["is_core"]:
            continue
        if dim_dws_state == "registered" and not in_dim_dws:
            continue
        if dim_dws_state == "missing" and in_dim_dws:
            continue
        if kw_l:
            hay = " ".join([
                dk, item["dim_name"], dom, eff_std, item["allowed_values"],
                item["description"], " ".join(item["aliases"]), item["source_hint"],
            ]).lower()
            if kw_l not in hay:
                continue
        items.append(row)

    # 发现未在注册中心登记 或 未落生产 dim.dim_dws_standard_map 的实库 dim 维度键
    all_used_keys = set(by_metric.keys()) | set(by_script.keys()) | set(live_dim_keys.keys())
    unregistered = []
    for k in sorted(all_used_keys - all_reg_keys):
        unregistered.append({
            "dim_key": k,
            "metric_cnt": max(len(by_metric.get(k, [])), len(live_dim_keys.get(k, []))),
            "script_cnt": len(by_script.get(k, [])),
            "suggested_canon": idx["alias_to_canon"].get(k, ""),
            "sample_metrics": by_metric.get(k, [])[:4],
            "sample_scripts": by_script.get(k, [])[:4],
        })

    missing_in_dim_dws = []
    if live_gbase:
        # 凡实库 dim 字段或有效指标出现的维度，都必须在 dim.dim_dws_standard_map 注册！
        check_pool = set(live_dim_keys.keys()) | all_used_keys
        for k in sorted(check_pool - set(dws_std_map.keys())):
            reg_info = by_key.get(k)
            missing_in_dim_dws.append({
                "dim_key": k,
                "dim_name": reg_info["dim_name"] if reg_info else k,
                "standard_no": reg_info["standard_no"] if reg_info else "",
                "live_metric_cnt": len(live_dim_keys.get(k, [])),
                "sample_metrics": live_dim_keys.get(k, [])[:4],
            })

    total_reg = len(all_reg_keys)
    active_reg = sum(1 for k in all_reg_keys if (by_key.get(k) or {}).get("status", "active") == "active")
    bound_cnt = sum(
        1 for dk in all_reg_keys
        if ((dws_std_map.get(dk) or {}).get("standard_no") or (by_key.get(dk) or {}).get("standard_no"))
    )
    used_reg = sum(1 for dk in all_reg_keys if dk in all_used_keys)
    dim_dws_cov = round(
        100.0 * len(all_used_keys & set(dws_std_map.keys())) / max(1, len(all_used_keys)), 1
    ) if (live_gbase and all_used_keys) else (100.0 if live_gbase else 0.0)

    return {
        "summary": {
            "total_registered": total_reg,
            "active_count": active_reg,
            "compat_count": sum(1 for x in by_key.values() if x["status"] == "compat"),
            "deprecated_count": sum(1 for x in by_key.values() if x["status"] == "deprecated"),
            "core_count": sum(1 for x in by_key.values() if x["is_core"]),
            "bound_standard_count": bound_cnt,
            "gbase_synced_count": len(dws_std_map),
            "dim_dws_registered_count": len(dws_std_map),
            "live_dim_keys_count": len(live_dim_keys),
            "live_dim_scanned": live_dim_ok,
            "missing_in_dim_dws_count": len(missing_in_dim_dws),
            "dim_dws_coverage_rate": dim_dws_cov,
            "used_count": used_reg,
            "unregistered_count": len(unregistered),
            "registration_rate": round(
                100.0 * len(all_used_keys & all_reg_keys) / max(1, len(all_used_keys)), 1
            ) if all_used_keys else 100.0,
            "live_gbase": live_gbase,
        },
        "domains": [{"name": d, "count": domain_counts.get(d, 0)} for d in DIM_DOMAINS],
        "items": items,
        "unregistered": unregistered,
        "missing_in_dim_dws": missing_in_dim_dws,
    }


def get_dimension_detail(dim_key: str) -> dict[str, Any]:
    """单个标准维度的完整详情：注册属性、引用指标、引用加工脚本、绑定标准码值预览。"""
    ensure_seeded()
    dk = (dim_key or "").strip().upper()
    if not dk:
        raise ValueError("维度键不能为空")
    idx = get_registry_index()
    dws_std_map, std_names, live_gbase = _live_dws_std_map()
    live_bind = dws_std_map.get(dk) or {}
    in_dim_dws = dk in dws_std_map
    item = idx["by_key"].get(dk)
    if not item:
        if in_dim_dws:
            item = {
                "dim_key": dk,
                "dim_name": live_bind.get("dim_name") or dk,
                "domain": "业务与产品分类",
                "data_type": "CODE" if live_bind.get("standard_no") else "VARCHAR",
                "status": "active",
                "standard_no": live_bind.get("standard_no") or "",
                "allowed_values": "",
                "aliases": [],
                "source_hint": "dim.dim_dws_standard_map（生产直采）",
                "is_core": False,
                "replace_key": "",
                "description": "已在生产 dim.dim_dws_standard_map 注册，可直接点击编辑补充八大域与业务定义。",
                "owner": "数据中台组",
                "created_at": "",
                "updated_at": "",
            }
        else:
            raise KeyError(f"未在统一维度注册中心找到维度: {dk}")

    by_metric, by_script = _collect_usage_maps()
    eff_std = live_bind.get("standard_no") or item["standard_no"]

    code_values: list[dict[str, str]] = []
    if eff_std:
        try:
            snap = dim_codes.snapshot(refresh=False)
            for code, labels in sorted(snap["standard"].get(eff_std, {}).items())[:60]:
                code_values.append({"code": str(code), "label": " / ".join(sorted(labels))})
        except Exception:
            for r in gov_store.query_all(
                "SELECT code, label FROM std_code_values WHERE UPPER(code_set)=? ORDER BY code LIMIT 60",
                (eff_std,),
            ):
                code_values.append({"code": str(r["code"]), "label": str(r["label"])})

    return {
        "dimension": {
            **item,
            "standard_no": eff_std,
            "standard_name": std_names.get(eff_std, ""),
            "in_dim_dws": in_dim_dws,
            "dim_dws_name": live_bind.get("dim_name") or "",
            "gbase_synced": in_dim_dws,
            "live_gbase": live_gbase,
        },
        "metrics": by_metric.get(dk, []),
        "scripts": by_script.get(dk, []),
        "code_values": code_values,
        "available_standards": [
            {"no": no, "name": nm}
            for no, nm in sorted(std_names.items())
        ],
    }


def upsert_dimension(payload: dict[str, Any]) -> dict[str, Any]:
    """新增或更新标准维度（严格校验大写规范键名与别名不冲突，更新后全平台即时生效）。"""
    ensure_seeded()
    if not isinstance(payload, dict):
        raise ValueError("请求体须为 JSON 对象")
    dk = str(payload.get("dim_key") or "").strip().upper()
    if not dk or not _CANONICAL_KEY_RE.match(dk):
        raise ValueError("维度键须为全大写英文字母、数字与下划线组成（字母开头，≤64字符），如 CUST_ID")
    if dk in _RESERVED_KEYS:
        raise ValueError(f"维度键 {dk} 为平台保留字段名，禁止注册")

    dim_name = str(payload.get("dim_name") or "").strip()[:60]
    if not dim_name:
        raise ValueError("请填写维度中文业务名称")
    domain = str(payload.get("domain") or "业务与产品分类").strip()
    if domain not in DIM_DOMAINS:
        raise ValueError(f"不支持的维度域: {domain}（可选: {' / '.join(DIM_DOMAINS)}）")
    data_type = str(payload.get("data_type") or "VARCHAR").strip().upper()
    if data_type not in ALLOWED_DATA_TYPES:
        raise ValueError(f"不支持的数据类型: {data_type}")
    status = str(payload.get("status") or "active").strip().lower()
    if status not in ALLOWED_STATUSES:
        raise ValueError(f"不支持的维度状态: {status}")

    standard_no = str(payload.get("standard_no") or "").strip().upper()[:60]
    allowed_values = str(payload.get("allowed_values") or "").strip()[:400]
    aliases = _parse_aliases(payload.get("aliases"))
    source_hint = str(payload.get("source_hint") or "").strip()[:160]
    is_core = 1 if payload.get("is_core") else 0
    replace_key = str(payload.get("replace_key") or "").strip().upper()[:64]
    description = str(payload.get("description") or "").strip()[:600]
    owner = str(payload.get("owner") or "").strip()[:60]

    # 检查别名是否与其他活跃维度冲突
    idx = get_registry_index()
    if status == "active":
        conflict_target = idx["alias_to_canon"].get(dk)
        if conflict_target and conflict_target != dk:
            raise ValueError(f"维度键 {dk} 已被登记为标准维度 {conflict_target} 的历史非标别名，请勿重复注册")

    now = _now()
    gov_store.execute_write(
        """
        INSERT INTO dim_registry (
            dim_key, dim_name, domain, data_type, standard_no, allowed_values,
            aliases_json, source_hint, is_core, status, replace_key, description, owner, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(dim_key) DO UPDATE SET
            dim_name=excluded.dim_name,
            domain=excluded.domain,
            data_type=excluded.data_type,
            standard_no=excluded.standard_no,
            allowed_values=excluded.allowed_values,
            aliases_json=excluded.aliases_json,
            source_hint=excluded.source_hint,
            is_core=excluded.is_core,
            status=excluded.status,
            replace_key=excluded.replace_key,
            description=excluded.description,
            owner=excluded.owner,
            updated_at=excluded.updated_at
        """,
        (
            dk, dim_name, domain, data_type, standard_no, allowed_values,
            json.dumps(aliases, ensure_ascii=False), source_hint,
            is_core, status, replace_key, description, owner, now,
        ),
    )
    _sync_runtime_labels()

    # 默认同步注册/更新至生产 DIM 层 dim.dim_dws_standard_map（前端可查可注册！）
    sync_dim_dws = bool(payload.get("sync_dim_dws", True))
    dim_dws_synced = False
    dim_dws_msg = "仅保存至本地维度注册中心"
    if sync_dim_dws:
        dim_dws_synced, dim_dws_msg = _sync_single_to_dim_dws(
            dk, dim_name, standard_no, operator=str(payload.get("operator") or "platform")
        )
        if dim_dws_synced:
            gov_store.execute_write(
                """INSERT INTO metric_sync_audit (
                    created_at, metric_code, direction, target_system, operator, parity_passed,
                    before_json, after_json, diff_summary, status
                ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    now, dk, "dim_register_dws", "gbase_dim_dws_standard_map",
                    str(payload.get("operator") or "platform"), 1,
                    "{}",
                    json.dumps({"dim": dk, "dim_name": dim_name, "standard_no": standard_no or None}, ensure_ascii=False),
                    dim_dws_msg, "success",
                ),
            )
    det = get_dimension_detail(dk)
    det["dim_dws_synced"] = dim_dws_synced
    det["dim_dws_message"] = dim_dws_msg
    det["dim_dws_sync"] = {"synced": dim_dws_synced, "message": dim_dws_msg}
    return det


def sync_all_to_dim_dws(keys: Optional[list[str]] = None, operator: str = "platform") -> dict[str, Any]:
    """扫描实库 dws_metric_val(_st).dim 与统一维度中心，一键将所有缺失或变更维度注册至生产 dim.dim_dws_standard_map。"""
    ensure_seeded()
    idx = get_registry_index()
    by_key = idx["by_key"]
    live_keys, live_ok = scan_live_metric_dim_keys(refresh=True)
    snap = dim_codes.snapshot(refresh=True)
    existing_map = {str(r.get("dim") or "").strip().upper(): r for r in snap["records"].get("dws", []) if r.get("dim")}

    target_keys = sorted({str(k).strip().upper() for k in keys if str(k).strip()}) if keys else sorted(
        set(by_key.keys()) | set(live_keys.keys())
    )
    now = _now()
    synced: list[str] = []
    skipped: list[str] = []
    errors: list[str] = []
    for dk in target_keys:
        reg = by_key.get(dk)
        dname = (reg["dim_name"] if reg else query.dim_label(dk.lower()))[:60]
        std_no = (reg["standard_no"] if reg else VERIFIED_STANDARD_MAP.get(dk, "")) or None
        if std_no and std_no not in snap["standard"]:
            std_no = None
        if not reg:
            # 顺手补录到本地 dim_registry 保证双端一致
            gov_store.execute_write(
                """INSERT OR IGNORE INTO dim_registry (
                    dim_key, dim_name, domain, data_type, standard_no, allowed_values,
                    aliases_json, source_hint, is_core, status, replace_key, description, owner, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (dk, dname, "业务与产品分类", "CODE" if std_no else "VARCHAR", std_no or "",
                 "", "[]", "", 0, "active", "", "从实库 dim JSON 自动发现并注册", operator, now),
            )
        existing = existing_map.get(dk)
        after_row = {"dim": dk, "dim_name": dname, "standard_no": std_no}
        if existing == after_row:
            skipped.append(dk)
            continue
        try:
            dim_codes.save_record("dws", existing, after_row)
            synced.append(dk)
        except Exception as exc:
            errors.append(f"{dk}: {exc}")

    _sync_runtime_labels()
    if synced:
        gov_store.execute_write(
            """INSERT INTO metric_sync_audit (
                created_at, metric_code, direction, target_system, operator, parity_passed,
                before_json, after_json, diff_summary, status
            ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (
                now, f"BATCH({len(synced)})", "dim_register_dws", "gbase_dim_dws_standard_map",
                operator, 1, "{}",
                json.dumps({"synced": synced[:30]}, ensure_ascii=False),
                f"批量同步 {len(synced)} 项维度至生产 dim.dim_dws_standard_map（跳过已是最新 {len(skipped)} 项）",
                "success" if not errors else "partial",
            ),
        )
    return {
        "live_dim_scanned": live_ok,
        "live_dim_keys_count": len(live_keys),
        "synced_count": len(synced),
        "synced_keys": synced,
        "skipped_count": len(skipped),
        "errors": errors,
        "total_dim_dws": len(dim_codes.snapshot(refresh=True)["records"].get("dws", [])),
    }


def delete_dimension(dim_key: str) -> dict[str, Any]:
    """安全删除零引用维度；若仍被指标或 SQL 脚本引用则阻断删除，引导改为废弃状态。"""
    ensure_seeded()
    dk = (dim_key or "").strip().upper()
    if not dk:
        raise ValueError("维度键不能为空")
    idx = get_registry_index()
    if dk not in idx["by_key"]:
        raise KeyError(f"未找到维度: {dk}")
    by_metric, by_script = _collect_usage_maps()
    mcnt = len(by_metric.get(dk, []))
    scnt = len(by_script.get(dk, []))
    if mcnt > 0 or scnt > 0:
        raise ValueError(
            f"维度 {dk} 仍被 {mcnt} 个现行指标及 {scnt} 个加工脚本引用，禁止物理删除；"
            "请将其状态改为 deprecated 并填写替代标准键 replace_key。"
        )
    gov_store.execute_write("DELETE FROM dim_registry WHERE dim_key = ?", (dk,))
    _sync_runtime_labels()
    return {"deleted": dk}


def bind_standard_code(dim_key: str, standard_no: str, sync_gbase: bool = True, operator: str = "platform") -> dict[str, Any]:
    """将标准维度绑定至数据标准码表，并可选受控同步至生产 dim.dim_dws_standard_map（含审计与校验）。"""
    ensure_seeded()
    dk = (dim_key or "").strip().upper()
    std = (standard_no or "").strip().upper()
    idx = get_registry_index()
    item = idx["by_key"].get(dk)
    if not item:
        raise KeyError(f"未在统一维度注册中心找到维度: {dk}")

    gbase_synced = False
    gbase_msg = "仅保存至本地维度注册中心"
    before_std = item["standard_no"]

    if sync_gbase:
        try:
            snap = dim_codes.snapshot(refresh=True)
            if std and std not in snap["standard"]:
                raise ValueError(f"标准编号 {std} 未在生产 dim.dim_dw_standard_code 中登记")
            existing = next((r for r in snap["records"].get("dws", []) if str(r.get("dim") or "").upper() == dk), None)
            after_row = {"dim": dk, "dim_name": item["dim_name"][:60], "standard_no": std or None}
            dim_codes.save_record("dws", existing, after_row)
            gbase_synced = True
            gbase_msg = f"已安全同步至生产 dim.dim_dws_standard_map ({dk} -> {std or '无码表'})"
        except ValueError:
            raise
        except Exception as exc:
            gbase_msg = f"生产库暂不可达，已保存至本地注册中心（{exc}）"

    now = _now()
    gov_store.execute_write(
        "UPDATE dim_registry SET standard_no = ?, updated_at = ? WHERE dim_key = ?",
        (std, now, dk),
    )
    gov_store.execute_write(
        """INSERT INTO metric_sync_audit (
            created_at, metric_code, direction, target_system, operator, parity_passed,
            before_json, after_json, diff_summary, status
        ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            now, dk, "dim_bind_std",
            "gbase_dim_dws_standard_map" if gbase_synced else "local_gov_db",
            operator, 1,
            json.dumps({"dim_key": dk, "standard_no": before_std}, ensure_ascii=False),
            json.dumps({"dim_key": dk, "standard_no": std}, ensure_ascii=False),
            f"{dk}: standard_no {before_std or '(无)'} -> {std or '(解绑)'}",
            "success",
        ),
    )
    return {
        "dim_key": dk,
        "standard_no": std,
        "gbase_synced": gbase_synced,
        "message": gbase_msg,
        "detail": get_dimension_detail(dk),
    }


def audit_dimensions() -> dict[str, Any]:
    """全平台维度规范体检报告：注册覆盖率、未注册键、废弃别名违规、标准码表落标率。"""
    listing = list_dimensions()
    idx = get_registry_index()
    by_metric, by_script = _collect_usage_maps()

    alias_violations: list[dict[str, Any]] = []
    for alias, canon in sorted(idx["alias_to_canon"].items()):
        m_used = by_metric.get(alias, [])
        s_used = by_script.get(alias, [])
        if m_used or s_used:
            alias_violations.append({
                "alias_key": alias,
                "canonical_key": canon,
                "canonical_name": idx["by_key"][canon]["dim_name"],
                "metric_cnt": len(m_used),
                "script_cnt": len(s_used),
                "sample_metrics": m_used[:5],
                "sample_scripts": s_used[:5],
            })

    compat_in_use = [
        x for x in listing["items"]
        if x["status"] in ("compat", "deprecated") and (x["metric_cnt"] > 0 or x["script_cnt"] > 0)
    ]
    unbound_code_dims = [
        x for x in listing["items"]
        if x["data_type"] == "CODE" and not x["standard_no"] and x["status"] == "active"
    ]

    return {
        "summary": listing["summary"],
        "unregistered": listing["unregistered"],
        "missing_in_dim_dws": listing["missing_in_dim_dws"],
        "alias_violations": alias_violations,
        "compat_in_use": compat_in_use,
        "unbound_code_dims": unbound_code_dims,
        "domains": listing["domains"],
    }
