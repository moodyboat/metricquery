"""平台功能目录。更新后运行 python3 -m metricquery.navigation 同步离线页面。"""
from __future__ import annotations

import re
from dataclasses import dataclass
from html import escape
from pathlib import Path


@dataclass(frozen=True)
class Page:
    key: str
    title: str
    description: str

    @property
    def space(self) -> str:
        if self.key in {"portal", "agent", "metrics", "kb", "reports"}:
            return "shared"
        if self.key == "dimensions" or any(self in group for group in WORKSPACES["治理与运维"].values()):
            return "warehouse"
        return "business"

    @property
    def href(self) -> str:
        return self.key + ".html"


# 每个工作台的第一项是默认页，检索和侧栏共用编排、名称和地址。
WORKSPACES = {
    "决策与协作": {
        "智能工作台": (Page("portal", "智能工作台", "查看经营趋势、处理待办、继续最近的分析"),),
        "经营驾驶舱": (Page("cockpit", "经营驾驶舱", "查看集团经营、司库资金和信贷风控，听取源启讲解"),),
        "经营报告": (Page("reports", "动态活报告", "撰写、演播和导出经营报告"),),
        "团队知识库": (Page("kb", "团队知识库", "检索文档，管理文件夹，上传制度和操作手册"),),
        "源启智能体": (Page("agent", "源启智能体", "查看智能体执行记录、回放任务并追问"),),
    },
    "分析与业务": {
        "指标查询": (Page("index", "指标查询", "组合指标，按维度筛选、分组和对比趋势"),),
        "指标体系": (
            Page("metrics", "指标目录与口径", "核对指标定义、加工逻辑和衍生规则"),
            Page("mindmap", "指标体系树", "在指标脑图中查看业务主题、趋势和预警"),
            Page("dimensions", "维度管理", "注册维度，检查引用和码表绑定"),
        ),
        "明细分析": (Page("explore", "明细分析", "浏览明细表，筛选、汇总和导出记录"),),
        "业财对账": (Page("reconcile", "业财对账", "核验业务指标与总账余额，排查差额和错期"),),
        "数据补录": (Page("bulu", "数据补录", "下发任务、填报、审核和归档数据"),),
    },
    "治理与运维": {
        "资产与标准": (
            Page("catalog", "资产目录", "查找物理表、字段、BI 数据集和监管表映射"),
            Page("mdm", "主数据", "查询组织、科目等主数据和服务接口"),
            Page("standards", "数据标准与码表", "维护数据元、值域和字段落标关系"),
        ),
        "血缘与研发": (
            Page("lineage", "数据血缘", "追溯表和字段的上下游关系与加工依据"),
            Page("ontology", "本体图谱", "查看业务实体、术语与语义关系"),
            Page("devstudio", "数仓研发", "检查 SQL 规范，解析字段血缘，生成 ETL 脚本"),
        ),
        "数据质量": (
            Page("alerts", "质量预警", "定位缺日、停更和数据量异动"),
            Page("rules", "检核规则", "执行质量检核，查看未通过规则和问题明细"),
            Page("quality-report", "质量月报", "汇总质量检核、预警和对账结果，导出月度报告"),
        ),
        "自动运维": (Page("ops", "自动运维", "巡检调度、质量和应用服务，跟进处置工单"),),
    },
}
BADGES = {"reconcile": "recon", "alerts": "alert", "ops": "ops"}
WEB = Path(__file__).with_name("web")


def pages():
    for group, workspaces in WORKSPACES.items():
        for name, items in workspaces.items():
            for page in items:
                yield group, name, page


def navigation_html(current: Page) -> str:
    lines = ['  <nav aria-label="主导航">']
    for group, workspaces in WORKSPACES.items():
        lines.append(f'    <div class="nav-group" role="group" aria-label="{escape(group)}">')
        for name, items in workspaces.items():
            first = items[0]
            active = current in items
            selected = ' aria-current="page"' if active and len(items) == 1 else ""
            badge = ""
            if first.key in BADGES:
                badge = f'<span class="navbadge" id="{BADGES[first.key]}-badge" style="display:none"></span>'
            link = (f'<a class="navtab" href="{first.href}"{selected} data-product="{first.space}">'
                    f'<span class="nav-label">{escape(name)}</span>{badge}</a>')
            if len(items) == 1:
                lines.append("      " + link)
                continue
            state = " active" if active else ""
            lines.append(f'      <div class="nav-branch{state}">')
            lines.append(f'        {link}')
            lines.append(f'        <button type="button" class="nav-expand" aria-label="{escape(name)}子菜单" '
                         f'aria-expanded="{str(active).lower()}" aria-controls="sub-{first.key}"></button>')
            hidden = "" if active else " hidden"
            lines.append(f'        <div class="nav-children" id="sub-{first.key}"{hidden}>')
            for page in items:
                selected = ' aria-current="page"' if page == current else ""
                lines.append(f'          <a href="{page.href}"{selected} data-product="{page.space}">{escape(page.title)}</a>')
            lines.extend(["        </div>", "      </div>"])
        lines.append("    </div>")
    return "\n".join(lines + ["  </nav>"])


def sync_page(html: str, page: Page) -> str:
    """保留静态交付与子路径部署，只更新指定的导航和标题区域。"""
    title = escape(page.title)
    for pattern, replacement in [
        (r'<html lang="zh-CN"[^>]*>', f'<html lang="zh-CN" data-product="{page.space}">'),
        (r'  <nav aria-label="主导航">.*?</nav>', navigation_html(page)),
        (r'<title>.*?</title>', f'<title>{title} · 企业数据资产与智能体平台</title>'),
        (r'<div class="work-title">.*?</h1>\s*</div>', f'<div class="work-title"><h1>{title}</h1></div>'),
    ]:
        html, count = re.subn(pattern, lambda _: replacement, html, count=1, flags=re.S)
        if not count:
            raise ValueError(f"{page.href} 未找到同步位置 {pattern}")
    return html


if __name__ == "__main__":
    for _, _, item in pages():
        path = WEB / item.href
        original = path.read_text(encoding="utf-8")
        updated = sync_page(original, item)
        if original != updated:
            path.write_text(updated, encoding="utf-8")
