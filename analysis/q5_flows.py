"""Q5 — Luồng đi–đến: tuyến chính, cấu trúc giữa các borough, khu vực phát/hút khách, bất đối xứng."""
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from common import BOROUGH_ORDER, REPORT, Context, choropleth, zone_lookup, zones_gdf


def run(ctx: Context) -> None:
    zl = zone_lookup()
    names = zl.set_index("zone").zone_name.to_dict()
    boro = zl.set_index("zone").borough.to_dict()

    # --- Top tuyến liên khu vực ---
    if ctx.has("q5b_top_routes_inter"):
        t = ctx.load("q5b_top_routes_inter").head(15)
        t["label"] = [f"{names.get(a, a)[:22]} → {names.get(b, b)[:22]}" for a, b in zip(t.pu, t["do"])]
        fig, ax = plt.subplots(figsize=(10, 6))
        ax.barh(t.label[::-1], t.trips[::-1], color="#8172B3")
        ax.set_title("15 tuyến (cặp khu vực khác nhau) đông nhất")
        ax.set_xlabel("Số chuyến")
        ctx.save(fig, "q5_top_routes")
        r = t.iloc[0]
        ctx.note("Q5", f"Tuyến đông nhất: {r.label} ({r.trips:,} chuyến)")

    if ctx.has("q5a_od_matrix"):
        od = ctx.load("q5a_od_matrix")
        od_all = od[od.band == "ALL"].copy()
        total = od_all.trips.sum()
        od_all["pu_b"] = od_all.pu.map(boro)
        od_all["do_b"] = od_all["do"].map(boro)

        # Ma trận borough (% tổng chuyến)
        m = od_all.groupby(["pu_b", "do_b"]).trips.sum().unstack(fill_value=0) / total * 100
        order = [b for b in BOROUGH_ORDER if b in m.index]
        m = m.reindex(index=order, columns=[b for b in BOROUGH_ORDER if b in m.columns]).fillna(0)
        fig, ax = plt.subplots(figsize=(7.5, 5.5))
        sns.heatmap(m, annot=True, fmt=".2f", cmap="Purples", ax=ax, cbar_kws={"label": "% tổng số chuyến"})
        ax.set_title("Cơ cấu chuyến đi giữa các borough (% tổng)")
        ax.set_xlabel("Borough trả khách")
        ax.set_ylabel("Borough đón khách")
        ctx.save(fig, "q5_borough_matrix")
        mm = m.loc["Manhattan", "Manhattan"] if "Manhattan" in m.index else float("nan")
        ctx.note("Q5", f"{mm:.1f}% chuyến đi bắt đầu và kết thúc trong Manhattan")

        # Tập trung: top 1% cặp OD chiếm bao nhiêu lưu lượng
        s = od_all.trips.sort_values(ascending=False)
        k = max(1, int(len(s) * 0.01))
        ctx.note("Q5", f"{len(s):,} cặp OD có chuyến; top 1% ({k:,} cặp) chiếm {s.head(k).sum() / total:.1%} số chuyến")

        # Bất đối xứng hai chiều của các cặp lớn
        pair = od_all[od_all.pu != od_all["do"]].set_index(["pu", "do"]).trips
        rev = pair.copy()
        rev.index = rev.index.swaplevel()
        both = pd.concat([pair.rename("ab"), rev.rename("ba")], axis=1).fillna(0)
        both = both[both.index.get_level_values(0) < both.index.get_level_values(1)]
        both["vol"] = both.ab + both.ba
        both["asym"] = (both.ab - both.ba).abs() / both.vol
        big = both.nlargest(200, "vol")
        top_asym = big.nlargest(5, "asym")
        top_asym.assign(a=[names.get(i[0]) for i in top_asym.index], b=[names.get(i[1]) for i in top_asym.index]) \
            .to_csv(ctx.results / "q5_asymmetric_pairs.csv", encoding="utf-8-sig")
        ctx.note("Q5", f"Trong 200 cặp hai chiều lớn nhất, chỉ số bất đối xứng TB {big.asym.mean():.2f}; "
                       f"lệch nhất: {names.get(top_asym.index[0][0])} ↔ {names.get(top_asym.index[0][1])} "
                       f"({top_asym.asym.iloc[0]:.2f})")

        # Bản đồ luồng tương tác (Folium)
        try:
            make_flow_map(od_all, names)
        except Exception as e:  # bản đồ tương tác là phần phụ, không chặn các bước khác
            print(f"  (bỏ qua bản đồ Folium: {e})")

    # --- Luồng ròng sáng / chiều ngày thường ---
    if ctx.has("q5d_net_flow"):
        nf = ctx.load("q5d_net_flow")
        nf = nf[nf.day_type == "WEEKDAY"].copy()
        min_events = 2000 if ctx.mode == "full" else 20
        nf = nf[nf.events >= min_events]
        nf["net_ratio"] = (nf.dropoffs - nf.pickups) / (nf.dropoffs + nf.pickups)
        fig, axes = plt.subplots(1, 2, figsize=(14, 7))
        for ax, band, title in zip(axes, ["AM_PEAK", "PM_PEAK"], ["Cao điểm sáng 7–9h", "Cao điểm chiều 16–19h"]):
            choropleth(ax, nf[nf.band == band], "net_ratio", f"Luồng ròng – {title} (ngày thường)", cmap="RdBu",
                       center_zero=True, legend_label="(trả − đón)/(trả + đón): xanh = hút khách, đỏ = phát khách")
        ctx.save(fig, "q5_net_flow_map")
        am = nf[nf.band == "AM_PEAK"].assign(name=lambda d: d.zone.map(names))
        src = am.nsmallest(3, "net_ratio")
        sink = am.nlargest(3, "net_ratio")
        ctx.note("Q5", "Sáng ngày thường – khu PHÁT khách mạnh nhất: " +
                 "; ".join(f"{n} ({v:+.2f})" for n, v in zip(src.name, src.net_ratio)))
        ctx.note("Q5", "Sáng ngày thường – khu HÚT khách mạnh nhất: " +
                 "; ".join(f"{n} ({v:+.2f})" for n, v in zip(sink.name, sink.net_ratio)))


def make_flow_map(od_all: pd.DataFrame, names: dict) -> None:
    import folium
    g = zones_gdf().to_crs(4326)
    cent = g.set_index("zone").geometry.representative_point()
    top = od_all[od_all.pu != od_all["do"]].nlargest(40, "trips")
    m = folium.Map(location=[40.73, -73.95], zoom_start=11, tiles="OpenStreetMap")
    mx = top.trips.max()
    for _, r in top.iterrows():
        a, b = cent.get(r.pu), cent.get(r["do"])
        if a is None or b is None:
            continue
        folium.PolyLine([(a.y, a.x), (b.y, b.x)], weight=1 + 9 * r.trips / mx, opacity=0.6,
                        tooltip=f"{names.get(r.pu)} → {names.get(r['do'])}: {r.trips:,} chuyến").add_to(m)
    out = REPORT / "interactive"
    out.mkdir(parents=True, exist_ok=True)
    m.save(str(out / "q5_top_routes_map.html"))
    print(f"  -> report/interactive/q5_top_routes_map.html")
