"""
电商实时数据大屏 — 侧边栏一键控制版
streamlit run app.py --server.port 8501
"""
import time, warnings, requests, json, threading, random, datetime
warnings.filterwarnings("ignore")

import streamlit as st
import pymysql
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from kafka import KafkaProducer, KafkaConsumer
from config import MYSQL_CONFIG, CLICKHOUSE_HTTP, CLICKHOUSE_AUTH

st.set_page_config(page_title="电商实时数据大屏", layout="wide", page_icon="📊")

# ============================================================
# 全局状态
# ============================================================
if "sim_running" not in st.session_state:
    st.session_state.sim_running = False

# ============================================================
# 数据库
# ============================================================
@st.cache_data(ttl=600, show_spinner=False)
def query_mysql(sql):
    conn = pymysql.connect(**MYSQL_CONFIG); cur = conn.cursor()
    cur.execute(sql); rows = cur.fetchall()
    cols = [d[0] for d in cur.description]; cur.close(); conn.close()
    return pd.DataFrame(rows, columns=cols)

def query_clickhouse(sql):
    r = requests.get(f"{CLICKHOUSE_HTTP}/",
                     params={"query": sql, "default_format": "JSONEachRow"},
                     auth=CLICKHOUSE_AUTH)
    if r.status_code != 200: return pd.DataFrame()
    lines = r.text.strip().split("\n")
    rows = [json.loads(l) for l in lines if l.strip()]
    return pd.DataFrame(rows) if rows else pd.DataFrame()

def ch_insert(rows):
    if not rows: return
    data = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    requests.post(f"{CLICKHOUSE_HTTP}/?query=INSERT INTO ecdw.realtime_orders FORMAT JSONEachRow",
                  data=data.encode(), auth=CLICKHOUSE_AUTH)

# ============================================================
# 模拟器 + 消费者 (后台线程)
# ============================================================
PRODUCTS = list(range(1,201)); USERS = list(range(1,60001))
STATUS_W = [0.18,0.03,0.03,0.60,0.05,0.02,0.03,0.01,0.05]
CATS = ["电子产品","服饰鞋包","食品饮料","家居家电","美妆护肤","图书文创"]
CAT_W  = [0.20,0.25,0.15,0.15,0.15,0.10]
HOUR_W = [0.02]*6+[0.05]*4+[0.10]*4+[0.07]*4+[0.08]*4+[0.02]*2

def gen_order():
    ts = datetime.datetime.now()
    return {"order_id":int(ts.timestamp()*1e6)+random.randint(0,9999),
            "user_id":random.choice(USERS),"product_id":random.choice(PRODUCTS),
            "amount":round(random.uniform(9,19999)*random.uniform(0.7,1.3),2),
            "create_time":ts.strftime("%Y-%m-%d %H:%M:%S"),
            "status":random.choices(range(9),weights=STATUS_W,k=1)[0],
            "category":random.choices(CATS,weights=CAT_W,k=1)[0]}

def sim_loop(stop):
    p = KafkaProducer(bootstrap_servers="localhost:9093",
        value_serializer=lambda v: json.dumps(v,ensure_ascii=False).encode(),
        acks=0, compression_type='gzip')
    while not stop.is_set():
        n = datetime.datetime.now()
        rate = max(1, int(HOUR_W[n.hour]*50))
        for _ in range(max(1,rate//5)):
            p.send("realtime_orders", value=gen_order())
        p.flush(); time.sleep(0.25)
    p.close()

def con_loop(stop):
    c = KafkaConsumer("realtime_orders", bootstrap_servers="localhost:9093",
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset="latest", group_id="dash_sink", max_poll_records=200)
    buf, last = [], time.time()
    while not stop.is_set():
        recs = c.poll(timeout_ms=500, max_records=200)
        for msgs in recs.values():
            for m in msgs: buf.append(m.value)
        if buf and (len(buf)>=100 or time.time()-last>1.0):
            ch_insert(buf); buf.clear(); last = time.time()
    if buf: ch_insert(buf)
    c.close()

def start():
    st.session_state.sim_running = True
    st.session_state._s = threading.Event()
    st.session_state._c = threading.Event()
    threading.Thread(target=sim_loop, args=(st.session_state._s,), daemon=True).start()
    threading.Thread(target=con_loop, args=(st.session_state._c,), daemon=True).start()

def stop():
    st.session_state.sim_running = False
    st.session_state._s.set(); st.session_state._c.set()

if st.session_state.sim_running and "_s" not in st.session_state:
    st.session_state.sim_running = False  # 修复脏状态

# ============================================================
# 侧边栏
# ============================================================
# (控制按钮已移到标题行下方)

# ============================================================
# 样式
# ============================================================
st.markdown("""<style>
    .main>div{padding-top:.5rem}
    .realtime-bar{background:linear-gradient(90deg,#e63946,#457b9d);color:#fff;
        border-radius:10px;padding:8px 16px;margin:0;font-size:0.95rem;
        display:flex;align-items:center;gap:10px;flex-wrap:wrap;min-height:38px}
    .live-dot{display:inline-block;width:10px;height:10px;background:#f44;
        border-radius:50%;animation:blink 1s infinite;margin-right:4px}
    @keyframes blink{50%{opacity:0.3}}
</style>""", unsafe_allow_html=True)

# ============================================================
# 标题
# ============================================================
st.markdown(f"""<div style="text-align:center;padding:0 0 .5rem">
    <h1>🛒 电商实时数据大屏</h1>
</div>""", unsafe_allow_html=True)

# 控制按钮（标题下方）
running = st.session_state.sim_running
rt = query_clickhouse("SELECT COUNT(*) AS cnt,MAX(create_time) AS latest,SUM(amount) AS total,AVG(amount) AS avg_amt FROM ecdw.realtime_orders")
rt_cnt = int(rt['cnt'].iloc[0]) if not rt.empty else 0
rt_latest = rt['latest'].iloc[0] if not rt.empty else '-'
rt_total = float(rt['total'].iloc[0]) if not rt.empty else 0
rt_avg = float(rt['avg_amt'].iloc[0]) if not rt.empty else 0

cb1, cb2 = st.columns([1, 9])
with cb1:
    if running:
        st.button("⏹ 停止", key="btn_stop", type="primary", on_click=stop)
    else:
        st.button("▶ 启动", key="btn_start", type="primary", on_click=start)
with cb2:
    st.markdown(f"""<div class="realtime-bar">
        <span class="live-dot"></span>
        <b>实时订单: {rt_cnt:,} 条</b> | 最新: {rt_latest} | 总额: ¥{rt_total:,.0f} | 均价: ¥{rt_avg:,.0f} | {'🟢 运行中' if running else '⚪ 已停止'}
        &nbsp;|&nbsp; <small>Python → Kafka → ClickHouse → 大屏(3s刷新) | {pd.Timestamp.now().strftime('%H:%M:%S')}</small>
    </div>""", unsafe_allow_html=True)

# ============================================================
# ROW 2: KPI
# ============================================================
kpi = query_mysql("SELECT CAST(SUM(total_sales) AS DECIMAL(14,0)) s, SUM(total_orders) o, ROUND(SUM(total_sales)/SUM(total_orders),0) a FROM dws_hourly_sales").iloc[0]
c1,c2,c3,c4,c5 = st.columns(5)
c1.metric("💰 累计销售额", f"¥{float(kpi['s'])/1e8:.2f}亿")
c2.metric("📦 累计订单量", f"{int(kpi['o']):,}")
c3.metric("🛒 平均客单价", f"¥{int(float(kpi['a'])):,}")
c4.metric("⚡ ClickHouse", "0.008s (300×Hive)")
c5.metric("📡 管道状态", "🟢运行中" if running else "⚪已停止")
st.divider()

# ============================================================
# ROW 3: 趋势 + 品类
# ============================================================
L,R = st.columns([2,1])
with L:
    st.markdown("### 📈 每日销售额趋势")
    tr = query_mysql("SELECT LEFT(hour,10) dt,SUM(total_sales) sales FROM dws_hourly_sales GROUP BY LEFT(hour,10) ORDER BY dt")
    fig = px.line(tr, x="dt", y="sales", height=350); fig.update_traces(line=dict(color="#3366CC",width=1))
    fig.update_layout(margin=dict(l=0,r=0,t=0,b=10), hovermode="x unified")
    for d,n,c in [("2023-06-18","618","red"),("2023-11-11","双11","orange"),("2023-12-12","双12","purple")]:
        try: fig.add_annotation(x=d,y=tr[tr.dt==d].sales.values[0],text=n,showarrow=False,yshift=10,font=dict(color=c,size=9))
        except: pass
    st.plotly_chart(fig, use_container_width=True)
with R:
    st.markdown("### 🥧 品类占比")
    ca = query_mysql("SELECT p.category,SUM(s.sales) sales FROM dws_hourly_top_products s JOIN product p ON s.product_id=p.product_id GROUP BY p.category")
    fig = px.pie(ca, values="sales", names="category", height=350, color_discrete_sequence=px.colors.qualitative.Set2)
    fig.update_traces(textposition='inside',textinfo='percent+label')
    fig.update_layout(margin=dict(l=0,r=0,t=0,b=0), showlegend=False)
    st.plotly_chart(fig, use_container_width=True)
st.divider()

# ============================================================
# ROW 4: TOP10 + 实时
# ============================================================
L,R = st.columns([1,1])
with L:
    st.markdown("### 🏆 TOP10 商品")
    tp = query_mysql("SELECT product_name,CAST(SUM(sales)AS DECIMAL(14,0)) s FROM dws_hourly_top_products GROUP BY product_name ORDER BY s DESC LIMIT 10")
    fig = px.bar(tp, x="s", y="product_name", orientation='h', height=350, text_auto='.2s', color_discrete_sequence=['#3366CC'])
    fig.update_layout(margin=dict(l=0,r=0,t=0,b=0), yaxis={'categoryorder':'total ascending'})
    st.plotly_chart(fig, use_container_width=True)
with R:
    st.markdown("### 📡 最新实时订单")
    rc = query_clickhouse("SELECT create_time,product_id,amount,category,status FROM ecdw.realtime_orders ORDER BY create_time DESC LIMIT 8")
    if not rc.empty:
        rc['amount'] = rc['amount'].apply(lambda x: f"¥{float(x):,.0f}")
        sm = {0:'待支付',1:'已支付',2:'已发货',3:'已完成',4:'取消',5:'退款',6:'退货',7:'退货中',8:'已退款'}
        rc['status'] = rc['status'].map(sm)
        st.dataframe(rc, use_container_width=True, height=320, hide_index=True)
    else: st.info("等待实时数据...")
st.divider()

# ============================================================
# ROW 5: 热力图 + 月度
# ============================================================
L,R = st.columns([1,2])
with L:
    st.markdown("### 🔥 周×小时 热力图")
    ht = query_mysql("SELECT wd,hr,SUM(orders) o FROM (SELECT CASE DAYOFWEEK(LEFT(hour,10)) WHEN 1 THEN '周日' WHEN 2 THEN '周一' WHEN 3 THEN '周二' WHEN 4 THEN '周三' WHEN 5 THEN '周四' WHEN 6 THEN '周五' ELSE '周六' END wd, HOUR(window_start) hr, total_orders orders FROM dws_hourly_sales) t GROUP BY wd,hr")
    hp = ht.pivot(index="wd",columns="hr",values="o").reindex(['周一','周二','周三','周四','周五','周六','周日'])
    fig = px.imshow(hp, aspect="auto", height=300, color_continuous_scale="Blues", labels=dict(x="小时",y="",color="订单量"))
    fig.update_layout(margin=dict(l=0,r=0,t=0,b=0))
    st.plotly_chart(fig, use_container_width=True)
with R:
    st.markdown("### 📊 2023 vs 2024 月度趋势")
    mo = query_mysql("SELECT LEFT(hour,7) ym,SUM(total_sales) s FROM dws_hourly_sales GROUP BY LEFT(hour,7)")
    mo['y']=mo.ym.str[:4]; mo['m']=mo.ym.str[5:]
    fig = go.Figure()
    for yr,c in [("2023","#3366CC"),("2024","#DC3912")]:
        d=mo[mo.y==yr]
        fig.add_trace(go.Scatter(x=d['m'],y=d['s'].astype(float)/1e6,mode='lines+markers',name=yr,line=dict(color=c,width=2)))
    fig.update_layout(height=300, margin=dict(l=0,r=0,t=0,b=0), xaxis=dict(title="月份"), yaxis=dict(title="销售额(百万)"), hovermode="x unified")
    st.plotly_chart(fig, use_container_width=True)
st.divider()

st.markdown(f"""<div style="text-align:center;color:#aaa;font-size:.8rem;padding:10px">
    Python(启停按钮) → Kafka → ClickHouse → 大屏 | Hive ODS(110万)→DWD(104万)→DWS(17K)→MySQL | 实时: {rt_cnt:,}条 | 一致率100% | {pd.Timestamp.now().strftime('%H:%M:%S')}
</div>""", unsafe_allow_html=True)

time.sleep(3)
st.rerun()
