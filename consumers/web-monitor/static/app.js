(() => {
  let eventSource = null;
  let paused = false;
  let nextCursor = null;

  const healthDot = document.getElementById("health-dot");
  const badgeDb = document.getElementById("badge-db");
  const badgeDq = document.getElementById("badge-dq");
  const badgePending = document.getElementById("badge-pending");
  const badgeDlq = document.getElementById("badge-dlq");
  const liveFeed = document.getElementById("live-feed");
  const btnLoadMore = document.getElementById("btn-load-more");
  const sseStatus = document.getElementById("sse-status");
  const resyncBanner = document.getElementById("resync-banner");

  function clearAndAppend(container, nodes) {
    container.replaceChildren(...nodes);
  }

  function makeEl(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
  }

  function activateTab(tabName) {
    document.querySelectorAll(".tab").forEach((t) => {
      t.classList.toggle("active", t.dataset.tab === tabName);
    });
    document.querySelectorAll(".panel").forEach((p) => {
      p.classList.toggle("active", p.id === `panel-${tabName}`);
    });
    if (tabName === "live" && !eventSource) {
      loadLiveEvents(false);
      connectStream();
    } else if (tabName === "ops") {
      loadOps();
    }
  }

  function openStockView(code) {
    document.getElementById("stock-code-input").value = code;
    activateTab("stock");
    loadStockView();
  }

  async function refreshHealth() {
    try {
      const res = await fetch("/v1/health/pipeline");
      const data = await res.json();
      const dq = data.data_quality_status || data.status || "degraded";
      healthDot.className = `dot ${dq}`;
      badgeDb.textContent = `DB: ${data.db} (${data.liveness || "ok"})`;
      badgeDb.className = `badge ${data.db === "ok" ? "" : "err"}`;
      badgeDq.textContent = `DQ: ${dq}`;
      badgeDq.className = `badge ${dq === "ok" ? "" : dq === "warning" ? "warn" : "err"}`;
      badgePending.textContent = `PENDING: ${data.queue_pending}`;
      badgePending.className = `badge ${data.queue_pending > 100 ? "warn" : ""}`;
      badgeDlq.textContent = `DLQ: ${data.dlq_unprocessed}`;
      badgeDlq.className = `badge ${data.dlq_unprocessed > 0 ? "warn" : ""}`;
      return data;
    } catch {
      healthDot.className = "dot degraded";
      badgeDb.textContent = "DB: 오류";
      badgeDb.className = "badge err";
      return null;
    }
  }

  async function loadBriefing() {
    const tradeDate = document.getElementById("briefing-date").value.trim() || "today";
    const version = document.getElementById("briefing-version").value.trim();
    const meta = document.getElementById("briefing-meta");
    meta.textContent = "불러오는 중...";
    try {
      const qs = version ? `?version=${encodeURIComponent(version)}` : "";
      const res = await fetch(`/v1/briefings/premarket/${encodeURIComponent(tradeDate)}${qs}`);
      if (!res.ok) {
        meta.textContent = `브리핑 없음 (${res.status})`;
        clearAndAppend(document.getElementById("macro-list"), [makeEl("div", "meta", "데이터 없음")]);
        clearAndAppend(document.getElementById("theme-list"), []);
        clearAndAppend(document.getElementById("dart-list"), []);
        clearAndAppend(document.getElementById("news-cluster-list"), []);
        return;
      }
      const data = await res.json();
      const inputStatus = data.input_status_json || {};
      const qFlag = inputStatus.queue_complete === false ? "큐 미완료" : "큐 완료";
      const cacheHdr = res.headers.get("X-Cache");
      meta.textContent = `${data.trade_date} · v${data.version} · ${qFlag}${data.as_of_at ? ` · as_of=${data.as_of_at}` : ""}${cacheHdr ? ` · cache=${cacheHdr}` : ""}`;

      const symbols = (data.us_macro_json && data.us_macro_json.symbols) || {};
      const macroNodes = Object.entries(symbols).map(([sym, info]) => {
        const box = makeEl("div", "item");
        const pct = typeof info.change_pct === "number" ? `${info.change_pct >= 0 ? "+" : ""}${info.change_pct.toFixed(2)}%` : info.status;
        box.append(makeEl("div", "item-title", `${sym} (${info.label || sym})`));
        box.append(makeEl("div", "item-sub", info.status === "ok" ? `${info.price} (${pct})` : `상태: ${info.status}`));
        return box;
      });
      clearAndAppend(document.getElementById("macro-list"), macroNodes.length ? macroNodes : [makeEl("div", "meta", data.us_macro_json?.status || "매크로 스냅샷 없음")]);

      const themeNodes = (data.us_to_kr_themes_json || []).map((ev) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", `[${ev.event_kind}] ${ev.title}`));
        box.append(makeEl("div", "item-sub", `연관 그룹: ${(ev.kr_groups || []).join(", ") || "미매핑"}`));
        return box;
      });
      clearAndAppend(document.getElementById("theme-list"), themeNodes.length ? themeNodes : [makeEl("div", "meta", "연관 이슈 없음")]);

      const dartNodes = (data.dart_overnight_json || []).map((ev) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", ev.title));
        const chips = makeEl("div", "chips");
        chips.append(makeEl("span", "chip", `중요도 ${ev.importance_score}`));
        if (ev.is_correction) chips.append(makeEl("span", "chip corr", ev.correction_type || "정정공시"));
        box.append(chips);
        return box;
      });
      clearAndAppend(document.getElementById("dart-list"), dartNodes.length ? dartNodes : [makeEl("div", "meta", "핵심 DART 공시 없음")]);

      const newsNodes = (data.news_clusters_json || []).map((ev) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", ev.title));
        box.append(makeEl("div", "item-sub", ev.cluster_size > 1 ? `유사 ${ev.cluster_size}건 묶음` : "단일 기사"));
        return box;
      });
      clearAndAppend(document.getElementById("news-cluster-list"), newsNodes.length ? newsNodes : [makeEl("div", "meta", "뉴스 클러스터 없음")]);
    } catch {
      meta.textContent = "조회 실패";
    }
  }

  function renderEventCard(ev) {
    const box = makeEl("div", "item");
    const titleWrap = makeEl("div", "item-title");
    if (ev.canonical_url) {
      const link = makeEl("a", "", ev.title);
      link.href = ev.canonical_url;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      titleWrap.append(link);
    } else {
      titleWrap.textContent = ev.title;
    }
    box.append(titleWrap);
    if (ev.summary_snippet) box.append(makeEl("div", "item-sub", ev.summary_snippet));

    const chips = makeEl("div", "chips");
    chips.append(makeEl("span", "chip", ev.event_kind));
    chips.append(makeEl("span", "chip", `중요도 ${ev.importance_score}`));
    if (ev.is_correction) {
      chips.append(makeEl("span", "chip corr", ev.correction_type || "정정"));
    }
    if (ev.linkage_status) {
      chips.append(makeEl("span", "chip corr", `계보:${ev.linkage_status}`));
    }
    for (const ent of ev.entities || []) {
      const label = ent.name_ko || ent.name_en || ent.primary_code;
      const chip = makeEl("span", ent.entity_type === "STOCK" ? "chip clickable" : "chip", label);
      if (ent.entity_type === "STOCK") {
        chip.title = `${ent.primary_code} (${ent.match_method}, ${ent.confidence})`;
        chip.addEventListener("click", () => openStockView(ent.primary_code));
      }
      chips.append(chip);
    }
    box.append(chips);

    // Provenance / Citation drilldown
    const prov = ev.provenance_json || {};
    const details = makeEl("details", "prov-box");
    details.append(makeEl("summary", "", "Provenance / 출처·정밀도 보기"));
    const lines = [
      `source=${prov.source_name || ev.source} | license=${prov.license_tier || prov.license || "-"} | tier=${prov.entitlement_tier || "-"}`,
      `published_at=${ev.published_at} (${prov.published_at_precision || "exact"}) | ingested_at=${ev.ingested_at}`,
      `seq=${ev.publish_seq ?? "-"} | parent=${ev.parent_event_id ?? "-"} | root=${ev.root_event_id ?? "-"} | trace_id=${prov.trace_id || "-"}`,
    ];
    details.append(makeEl("pre", "prov-pre", lines.join("\n")));
    box.append(details);
    return box;
  }

  async function loadLiveEvents(append = false) {
    const kind = document.getElementById("filter-kind").value;
    const minImp = document.getElementById("filter-importance").value;
    const includeDups = document.getElementById("filter-include-dups").checked;
    const params = new URLSearchParams({ limit: "20" });
    if (kind) params.set("event_kind", kind);
    if (Number(minImp) > 0) params.set("min_importance", minImp);
    if (includeDups) params.set("include_duplicates", "true");
    if (append && nextCursor) params.set("cursor", nextCursor);

    const res = await fetch(`/v1/events/live?${params.toString()}`);
    if (!res.ok) return;
    const data = await res.json();
    const cards = (data.items || []).map(renderEventCard);
    if (append) {
      liveFeed.append(...cards);
    } else {
      clearAndAppend(liveFeed, cards.length ? cards : [makeEl("div", "meta", "이벤트 없음")]);
    }
    nextCursor = data.next_cursor;
    btnLoadMore.hidden = !data.has_more;
  }

  function connectStream() {
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
    resyncBanner.hidden = true;
    if (paused) {
      sseStatus.textContent = "SSE 일시정지";
      return;
    }
    const kind = document.getElementById("filter-kind").value;
    const minImp = document.getElementById("filter-importance").value;
    const includeDups = document.getElementById("filter-include-dups").checked;
    const params = new URLSearchParams();
    if (kind) params.set("event_kind", kind);
    if (Number(minImp) > 0) params.set("min_importance", minImp);
    if (includeDups) params.set("include_duplicates", "true");
    const url = `/v1/events/stream${params.toString() ? `?${params.toString()}` : ""}`;

    eventSource = new EventSource(url);
    sseStatus.textContent = "SSE 연결 중...";
    eventSource.onopen = () => {
      sseStatus.textContent = "SSE 실시간 수신 중";
    };
    eventSource.addEventListener("market_event", (msg) => {
      if (paused) return;
      const ev = JSON.parse(msg.data);
      liveFeed.prepend(renderEventCard(ev));
    });
    eventSource.addEventListener("resync_required", (msg) => {
      const info = JSON.parse(msg.data || "{}");
      resyncBanner.textContent = `재동기화 필요: ${info.reason || "buffer_overflow"} — 최신 목록을 다시 불러옵니다.`;
      resyncBanner.hidden = false;
      loadLiveEvents(false);
    });
    eventSource.onerror = () => {
      sseStatus.textContent = "SSE 재연결 대기 중...";
    };
  }

  async function resolveEntity() {
    const q = document.getElementById("entity-query").value.trim();
    const out = document.getElementById("resolve-result");
    if (!q) return;
    const res = await fetch(`/v1/entities/resolve?q=${encodeURIComponent(q)}`);
    if (!res.ok) {
      out.textContent = "검색 실패";
      return;
    }
    const data = await res.json();
    const items = (data.items || []).slice(0, 5);
    if (!items.length) {
      out.textContent = "결과 없음";
      return;
    }
    clearAndAppend(
      out,
      items.map((item) => {
        const chip = makeEl(
          "button",
          "chip clickable",
          `${item.primary_code} (${item.name_ko || item.name_en || item.market})`
        );
        chip.type = "button";
        chip.addEventListener("click", () => openStockView(item.primary_code));
        return chip;
      })
    );
  }

  async function loadStockView() {
    const code = document.getElementById("stock-code-input").value.trim().toUpperCase();
    const asOf = document.getElementById("stock-asof-input").value.trim();
    const meta = document.getElementById("stock-meta");
    const tlList = document.getElementById("stock-timeline-list");
    const insSummary = document.getElementById("insider-summary");
    const insList = document.getElementById("insider-list");
    const instList = document.getElementById("institution-list");
    if (!code) return;

    meta.textContent = "조회 중...";
    const asOfQs = asOf ? `&as_of=${encodeURIComponent(asOf)}` : "";

    try {
      const [tlRes, insRes, instRes] = await Promise.all([
        fetch(`/v1/stocks/${encodeURIComponent(code)}/timeline?days=180&limit=30`),
        fetch(`/v1/stocks/${encodeURIComponent(code)}/insiders?days=365${asOfQs}`),
        fetch(`/v1/stocks/${encodeURIComponent(code)}/institutions?limit=30${asOfQs}`),
      ]);

      if (tlRes.ok) {
        const tl = await tlRes.json();
        meta.textContent = `${tl.market}:${tl.primary_code || tl.stock_code} · ${tl.name_ko || tl.name_en || ""} ${tl.bt2_group_name ? `(${tl.bt2_group_name})` : ""}`;
        const cards = (tl.items || []).map(renderEventCard);
        clearAndAppend(tlList, cards.length ? cards : [makeEl("div", "meta", "이벤트 없음")]);
      } else {
        meta.textContent = `종목 타임라인 없음 (${tlRes.status})`;
        clearAndAppend(tlList, [makeEl("div", "meta", "등록된 종목이 없습니다.")]);
      }

      if (insRes.ok) {
        const ins = await insRes.json();
        insSummary.textContent = `상태: ${ins.total_amount_status} | 총액(USD): ${ins.total_amount_usd ?? "미확정"} | 확인부분합: ${ins.confirmed_subtotal_usd} | 파생/채무 제외: ${ins.excluded_non_common_count}`;
        const nodes = (ins.items || []).map((row) => {
          const box = makeEl("div", "item");
          const ownerNames = (row.reporting_owners || []).map((o) => o.name || "?").join(", ");
          box.append(makeEl("div", "item-title", `[${row.form_type}/${row.amendment_action}] ${row.security_title} (${row.transaction_code || "-"})`));
          box.append(makeEl("div", "item-sub", `보고자: ${ownerNames || "-"} | 거래일: ${row.transaction_date || "-"} | 제출일: ${row.filing_date}`));
          box.append(makeEl("div", "item-sub", `${row.shares ?? "-"} ${row.shares_unit} × ${row.price_per_share ?? `미상(${row.price_missing_reason || "-"})`} ${row.price_unit} = ${row.computed_amount ?? "null"} ${row.currency}`));
          if (row.xml_url) {
            const link = makeEl("a", "meta", `원문 XML (${row.xml_xpath})`);
            link.href = row.xml_url;
            link.target = "_blank";
            link.rel = "noopener noreferrer";
            box.append(link);
          }
          return box;
        });
        clearAndAppend(insList, nodes.length ? nodes : [makeEl("div", "meta", "Form 4 거래 없음")]);
      }

      if (instRes.ok) {
        const inst = await instRes.json();
        const nodes = (inst.items || []).map((row) => {
          const box = makeEl("div", "item");
          box.append(makeEl("div", "item-title", `${row.institution_name} (${row.form_type}/${row.amendment_type})`));
          box.append(makeEl("div", "item-sub", `분기: ${row.period_of_report} | 제출: ${row.filing_date} | ${row.shares_or_prn_amt} ${row.amt_type} ($${row.value_usd})`));
          const qoqText = row.comparable
            ? `QoQ: ${row.qoq_shares_change} (${row.qoq_pct_change ?? "N/A"}%)`
            : `비교 보류: ${row.hold_reason || "-"}`;
          box.append(makeEl("div", "item-sub", qoqText));
          return box;
        });
        clearAndAppend(instList, nodes.length ? nodes : [makeEl("div", "meta", "13F 보유 내역 없음")]);
      }
    } catch {
      meta.textContent = "통합 조회 실패";
    }
  }

  async function loadOps() {
    const opsMeta = document.getElementById("ops-meta");
    const sourcesEl = document.getElementById("ops-sources-list");
    const batchesEl = document.getElementById("ops-batches-list");
    const dlqEl = document.getElementById("ops-dlq-list");
    opsMeta.textContent = "불러오는 중...";

    const [health, dlqRes] = await Promise.all([
      refreshHealth(),
      fetch("/v1/ops/dlq?limit=30"),
    ]);

    if (health) {
      opsMeta.textContent = `liveness=${health.liveness || "ok"} | dq=${health.data_quality_status || health.status} | trace_id=${health.trace_id}`;
      const srcNodes = Object.values(health.sources || {}).map((s) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", `${s.source} — ${s.last_status}`));
        box.append(makeEl("div", "item-sub", `req=${s.requests_succeeded}/${s.requests_total} (fail=${s.requests_failed}) | items=${s.source_items_returned} | inserted=${s.rows_inserted}`));
        box.append(makeEl("div", "item-sub", `성공: ${s.last_success_at || "-"} | 신규적재: ${s.last_event_ingested_at || "-"}`));
        if (s.last_error) box.append(makeEl("div", "item-sub err-text", s.last_error));
        return box;
      });
      clearAndAppend(sourcesEl, srcNodes.length ? srcNodes : [makeEl("div", "meta", "소스 폴링 이력 없음")]);

      const batchNodes = (health.recent_batch_runs || []).map((b) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", `[${b.status}] ${b.job_name} (${b.trade_date})`));
        box.append(makeEl("div", "item-sub", `rows=${b.rows_processed} | started=${b.started_at}`));
        if (b.error_message) box.append(makeEl("div", "item-sub err-text", b.error_message));
        return box;
      });
      clearAndAppend(batchesEl, batchNodes.length ? batchNodes : [makeEl("div", "meta", "배치 실행 이력 없음")]);
    }

    if (dlqRes.ok) {
      const dlqData = await dlqRes.json();
      const nodes = (dlqData.items || []).map((d) => {
        const box = makeEl("div", "item");
        box.append(makeEl("div", "item-title", `#${d.id} [${d.source}] ${d.error_type}`));
        box.append(makeEl("div", "item-sub", `raw_queue_id=${d.raw_queue_id ?? "-"} | created=${d.created_at}`));
        const btn = makeEl("button", "", "재처리 (PENDING 재투입)");
        btn.type = "button";
        btn.addEventListener("click", async () => {
          btn.disabled = true;
          const tokenEl = document.getElementById("ops-admin-token");
          const opsToken = tokenEl ? tokenEl.value.trim() : "";
          const headers = opsToken ? { "X-Ops-Token": opsToken } : {};
          const res = await fetch(`/v1/ops/dlq/${d.id}/reprocess`, {
            method: "POST",
            headers,
          });
          if (res.ok) {
            loadOps();
          } else {
            btn.disabled = false;
            btn.textContent = res.status === 403 ? "403 토큰 필요" : `재처리 실패 (${res.status})`;
          }
        });
        box.append(btn);
        return box;
      });
      clearAndAppend(dlqEl, nodes.length ? nodes : [makeEl("div", "meta", "미처리 DLQ 없음")]);
    }
  }

  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => activateTab(btn.dataset.tab));
  });

  document.getElementById("btn-load-briefing").addEventListener("click", loadBriefing);
  document.getElementById("filter-kind").addEventListener("change", () => {
    loadLiveEvents(false);
    connectStream();
  });
  document.getElementById("filter-importance").addEventListener("change", () => {
    loadLiveEvents(false);
    connectStream();
  });
  document.getElementById("filter-include-dups").addEventListener("change", () => {
    loadLiveEvents(false);
    connectStream();
  });
  document.getElementById("btn-toggle-stream").addEventListener("click", (e) => {
    paused = !paused;
    e.target.textContent = paused ? "재개" : "일시정지";
    connectStream();
  });
  document.getElementById("btn-load-more").addEventListener("click", () => loadLiveEvents(true));
  document.getElementById("btn-resolve").addEventListener("click", resolveEntity);
  document.getElementById("btn-load-stock").addEventListener("click", loadStockView);
  document.getElementById("btn-refresh-ops").addEventListener("click", loadOps);

  refreshHealth();
  setInterval(refreshHealth, 15000);
  loadBriefing();
})();
