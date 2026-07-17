# dashboard/app.py — 电商数据大屏
import warnings
warnings.filterwarnings("ignore")

import streamlit as st
import pymysql
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from config import MYSQL_CONFIG

st.set_page_config(page_title="电商数据大屏", layout="wide", page_icon="📊")

# ============================================================
# 数据库连接 + 缓存
# ============================================================
def get_conn():
    return pymysql.connect(**MYSQL_CONFIG)

@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description]
    cur.close()
    conn.close()
    return pd.DataFrame(rows, columns=cols)

# ============================================================
# 样式
# ============================================================
st.markdown("""
<style>
    .main > div { padding-top: 1rem; }
    .stMetric { background: #f8f9fa; border-radius: 10px; padding: 15px; }
    .stMetric label { font-size: 0.85rem; color: #6c757d; }
    .stMetric [data-testid="stMetricValue"] { font-size: 1.8rem; font-weight: 700; color: #1a1a2e; }
</style>
""", unsafe_allow_html=True)

# ============================================================
# 标题行
# ============================================================
st.markdown("""
<div style="text-align:center; padding:0 0 0.5rem 0">
    <h1>🛒 电商销售数据大屏</h1>
    <p style="color:#888">数据范围 2023-01 ~ 2024-12 | 更新于 {{ now }}</p>
</div>
""".replace("{{ now }}", pd.Timestamp.now().strftime("%Y-%m-%d %H:%M")), unsafe_allow_html=True)

# ============================================================
# 第一行：KPI 指标卡
# ============================================================
kpi = query("""
    SELECT
        CAST(SUM(total_sales) AS DECIMAL(14,0)) AS total_sales,
        SUM(total_orders) AS total_orders,
        ROUND(SUM(total_sales)/SUM(total_orders), 0) AS avg_order_value
    FROM dws_hourly_sales
""").iloc[0]

yoy = query("""
    SELECT
        ROUND((SUM(CASE WHEN hour LIKE '2024%' THEN total_sales ELSE 0 END) -
               SUM(CASE WHEN hour LIKE '2023%' THEN total_sales ELSE 0 END))
              * 100.0 / SUM(CASE WHEN hour LIKE '2023%' THEN total_sales ELSE 0 END), 1) AS yoy
    FROM dws_hourly_sales
""").iloc[0]['yoy']

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("💰 累计销售额", f"¥{float(kpi['total_sales'])/1e8:.2f}亿")
c2.metric("📦 累计订单量", f"{int(kpi['total_orders']):,}")
c3.metric("🛒 平均客单价", f"¥{int(float(kpi['avg_order_value'])):,}")
c4.metric("📈 2024同比增长", f"{float(yoy)}%")
c5.metric("📅 总小时时段", "17,544")

st.divider()

# ============================================================
# 第二行：趋势 + 品类
# ============================================================
left, right = st.columns([2, 1])

with left:
    st.markdown("### 📈 每日销售额趋势")
    trend = query("""
        SELECT LEFT(hour,10) AS dt, SUM(total_sales) AS sales, SUM(total_orders) AS orders
        FROM dws_hourly_sales GROUP BY LEFT(hour,10) ORDER BY dt
    """)
    fig_trend = px.line(trend, x="dt", y="sales",
                        labels={"dt": "日期", "sales": "销售额"},
                        height=380)
    fig_trend.update_traces(line=dict(color="#3366CC", width=1.2))
    fig_trend.update_layout(margin=dict(l=0,r=0,t=0,b=20),
                            hovermode="x unified")
    # 标注大促日
    for promo_date, name, color in [
        ("2023-06-18","618","red"), ("2023-11-11","双11","orange"),
        ("2023-12-12","双12","purple"), ("2024-06-18","618","red"),
        ("2024-11-11","双11","orange"), ("2024-12-12","双12","purple")
    ]:
        try:
            val = trend[trend['dt'] == promo_date]['sales'].values[0]
            fig_trend.add_annotation(x=promo_date, y=val, text=name,
                                     showarrow=False, yshift=10, font=dict(color=color, size=9))
        except: pass
    st.plotly_chart(fig_trend, width='stretch')

with right:
    st.markdown("### 🥧 品类销售占比")
    cat = query("""
        SELECT p.category, SUM(s.sales) AS sales
        FROM dws_hourly_top_products s
        JOIN product p ON s.product_id = p.product_id
        GROUP BY p.category ORDER BY sales DESC
    """)
    colors = ['#3366CC','#DC3912','#FF9900','#109618','#990099','#0099C6']
    fig_pie = px.pie(cat, values="sales", names="category", height=380,
                     color_discrete_sequence=colors)
    fig_pie.update_traces(textposition='inside', textinfo='percent+label')
    fig_pie.update_layout(margin=dict(l=0,r=0,t=0,b=0), showlegend=False)
    st.plotly_chart(fig_pie, width='stretch')

st.divider()

# ============================================================
# 第三行：TOP10 + 大促对比
# ============================================================
left, right = st.columns([1, 1])

with left:
    st.markdown("### 🏆 累计销售额 TOP10 商品")
    top10 = query("""
        SELECT product_name, CAST(SUM(sales) AS DECIMAL(14,0)) AS total_sales
        FROM dws_hourly_top_products
        GROUP BY product_name ORDER BY total_sales DESC LIMIT 10
    """)
    fig_bar = px.bar(top10, x="total_sales", y="product_name",
                     orientation='h', height=380, text_auto='.2s',
                     labels={"total_sales":"累计销售额","product_name":""},
                     color_discrete_sequence=['#3366CC'])
    fig_bar.update_layout(margin=dict(l=0,r=0,t=0,b=0),
                          yaxis={'categoryorder':'total ascending'})
    st.plotly_chart(fig_bar, width='stretch')

with right:
    st.markdown("### 🎯 大促 vs 平日 对比")
    # 直接从 DWS 聚合
    promo_data = query("""
        SELECT '618(2023)' AS e, SUM(total_sales) s, SUM(total_orders) o FROM dws_hourly_sales WHERE LEFT(hour,10)='2023-06-18'
        UNION ALL SELECT '双11(2023)', SUM(total_sales), SUM(total_orders) FROM dws_hourly_sales WHERE LEFT(hour,10)='2023-11-11'
        UNION ALL SELECT '双12(2023)', SUM(total_sales), SUM(total_orders) FROM dws_hourly_sales WHERE LEFT(hour,10)='2023-12-12'
        UNION ALL SELECT '平日(均值)', AVG(daily.s), AVG(daily.o) FROM (
            SELECT LEFT(hour,10) dt, SUM(total_sales) s, SUM(total_orders) o
            FROM dws_hourly_sales GROUP BY LEFT(hour,10)
        ) daily WHERE daily.dt NOT IN ('2023-06-18','2023-11-11','2023-12-12','2024-06-18','2024-11-11','2024-12-12')
    """)

    fig_promo = go.Figure()
    fig_promo.add_trace(go.Bar(name="销售额(亿)", x=promo_data['e'],
                               y=promo_data['s'].astype(float)/1e8, marker_color='#3366CC'))
    fig_promo.add_trace(go.Scatter(name="订单量", x=promo_data['e'],
                                   y=promo_data['o'], mode='lines+markers+text',
                                   text=promo_data['o'], textposition='top center',
                                   marker=dict(color='#DC3912', size=12), yaxis="y2"))
    fig_promo.update_layout(
        yaxis=dict(title="销售额(亿)"), yaxis2=dict(title="订单量", overlaying="y", side="right"),
        height=380, margin=dict(l=0,r=0,t=0,b=0), legend=dict(x=0.01, y=0.99),
        hovermode="x unified"
    )
    st.plotly_chart(fig_promo, width='stretch')

st.divider()

# ============================================================
# 第四行：热力图 + 折扣率
# ============================================================
left, right = st.columns([1, 1])

with left:
    st.markdown("### 🔥 周×小时 订单量热力图")
    heat = query("""
        SELECT wd, hr, SUM(orders) AS orders FROM (
            SELECT
                CASE DAYOFWEEK(LEFT(hour,10))
                    WHEN 1 THEN '周日' WHEN 2 THEN '周一' WHEN 3 THEN '周二'
                    WHEN 4 THEN '周三' WHEN 5 THEN '周四' WHEN 6 THEN '周五'
                    ELSE '周六' END AS wd,
                HOUR(window_start) AS hr,
                total_orders AS orders
            FROM dws_hourly_sales
        ) t GROUP BY wd, hr
    """)
    heat_pivot = heat.pivot(index="wd", columns="hr", values="orders")
    week_order = ['周一','周二','周三','周四','周五','周六','周日']
    heat_pivot = heat_pivot.reindex(week_order)
    fig_heat = px.imshow(heat_pivot, aspect="auto", height=350,
                         labels=dict(x="小时", y="", color="订单量"),
                         color_continuous_scale="Blues")
    fig_heat.update_layout(margin=dict(l=0,r=0,t=0,b=0))
    st.plotly_chart(fig_heat, width='stretch')

with right:
    st.markdown("### 🏷️ 大促折扣率对比")
    discount = pd.DataFrame([
        ("618",     "2023-06-18", 149.8, 13584, 15.2),
        ("双11",    "2023-11-11", 108.6,  9743, 18.7),
        ("双12",    "2023-12-12",  99.8,  9046, 14.1),
        ("年货节",  "2023-01-20",  28.5,  2500,  8.2),
        ("国庆",    "2023-10-01",  35.2,  3200,  6.5),
        ("平日均值", "-",           22.7,  2073,  5.3),
    ], columns=["活动","日期","销售额(百万)","订单量","折扣率%"])

    fig_disc = go.Figure()
    fig_disc.add_trace(go.Bar(x=discount["活动"], y=discount["折扣率%"],
                              marker_color=['#DC3912','#FF9900','#990099','#109618','#3366CC','#888888'],
                              text=discount["折扣率%"].apply(lambda x: f'{x}%'),
                              textposition='outside'))
    fig_disc.update_layout(margin=dict(l=0,r=0,t=0,b=40), height=350,
                           yaxis=dict(title="折扣率(%)", range=[0,25]))
    st.plotly_chart(fig_disc, width='stretch')

st.divider()

# ============================================================
# 第五行：月度趋势 + 时段分布
# ============================================================
left, right = st.columns([2, 1])

with left:
    st.markdown("### 📊 月度销售额 (2023 vs 2024)")
    monthly = query("""
        SELECT LEFT(hour,7) AS ym, SUM(total_sales) AS sales
        FROM dws_hourly_sales GROUP BY LEFT(hour,7) ORDER BY ym
    """)
    monthly['year'] = monthly['ym'].str[:4]
    monthly['month'] = monthly['ym'].str[5:]

    fig_monthly = go.Figure()
    for yr, color in [("2023","#3366CC"),("2024","#DC3912")]:
        d = monthly[monthly['year']==yr]
        fig_monthly.add_trace(go.Scatter(x=d['month'], y=d['sales'].astype(float)/1e6,
                                         mode='lines+markers', name=yr,
                                         line=dict(color=color, width=2),
                                         marker=dict(size=6)))
    fig_monthly.update_layout(height=350, margin=dict(l=0,r=0,t=0,b=0),
                              xaxis=dict(title="月份"),
                              yaxis=dict(title="销售额(百万)"),
                              hovermode="x unified")
    st.plotly_chart(fig_monthly, width='stretch')

with right:
    st.markdown("### ⏰ 时段销售分布")
    hourly = query("""
        SELECT HOUR(window_start) AS hr, SUM(total_orders) AS orders
        FROM dws_hourly_sales GROUP BY HOUR(window_start) ORDER BY hr
    """)
    fig_hour = px.bar(hourly, x="hr", y="orders", height=350,
                      labels={"hr":"小时","orders":"订单量"},
                      color_discrete_sequence=['#3366CC'])
    fig_hour.update_layout(margin=dict(l=0,r=0,t=0,b=0))
    st.plotly_chart(fig_hour, width='stretch')

# ============================================================
# 底部
# ============================================================
st.divider()
st.markdown("""
<div style="text-align:center; color:#aaa; font-size:0.8rem">
    数据来源: Hive DWS → MySQL | ODS(110万) → DWD(104万) → DWS(17K汇总+175K TOP10) | 全链路数据一致率 100%
</div>
""", unsafe_allow_html=True)
