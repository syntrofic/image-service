import React, { useCallback, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { Button } from "@astryxdesign/core/Button";
import { Theme } from "@astryxdesign/core/theme";
import { neutralTheme } from "@astryxdesign/theme-neutral/built";
import "./style.css";

const refreshInterval = 60_000;
const number = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 2 });
const clock = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai",
  hourCycle: "h23",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

function bytes(value) {
  if (value == null) return ["—", ""];
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return [number.format(value), units[unit]];
}

function duration(value) {
  if (value == null) return ["—", ""];
  if (value >= 1000) return [number.format(value / 1000), "s"];
  return [number.format(value), "ms"];
}

function count(value, unit) {
  return value == null ? ["—", ""] : [number.format(value), unit];
}

function Figure({ label, value, hint }) {
  const [amount, unit] = value;
  return (
    <article className="metric">
      <h2>{label}</h2>
      <p className="figure">{amount}<span>{unit}</span></p>
      <p className="metric-hint">{hint}</p>
    </article>
  );
}

function StorageBars({ stats }) {
  const permanent = bytes(stats?.permanent_bytes);
  const temporary = bytes(stats?.temporary_bytes);
  const occupied = stats?.stored_bytes || 0;
  const share = occupied ? stats.permanent_bytes / occupied * 100 : 0;
  return (
    <section className="detail storage" aria-labelledby="storage-heading">
      <h2 id="storage-heading">存储构成</h2>
      <div className="bar-track" aria-hidden="true">
        {occupied > 0 && <div className="bar-permanent" style={{ width: `${share}%` }} />}
        {occupied > 0 && <div className="bar-temporary" style={{ width: `${100 - share}%` }} />}
      </div>
      <dl className="storage-list">
        <div>
          <dt><span className="key permanent" />长期图片</dt>
          <dd>{permanent.filter(Boolean).join(" ")}</dd>
        </div>
        <div>
          <dt><span className="key temporary" />临时结果</dt>
          <dd>{temporary.filter(Boolean).join(" ")}</dd>
        </div>
      </dl>
    </section>
  );
}

function Dashboard() {
  const [stats, setStats] = useState(null);
  const [status, setStatus] = useState("loading");
  const active = useRef(null);

  const update = useCallback(async () => {
    if (active.current) return;
    const request = new AbortController();
    active.current = request;
    setStatus("loading");
    let timedOut = false;
    const deadline = window.setTimeout(() => {
      timedOut = true;
      request.abort();
    }, 10_000);
    try {
      const response = await fetch("/stats.json", { cache: "no-cache", signal: request.signal });
      if (!response.ok) throw new Error("Stats unavailable");
      const data = await response.json();
      setStats(data);
      setStatus("ready");
    } catch {
      if (!request.signal.aborted || timedOut) setStatus("offline");
    } finally {
      window.clearTimeout(deadline);
      if (active.current === request) active.current = null;
    }
  }, []);

  useEffect(() => {
    update();
    const timer = window.setInterval(update, refreshInterval);
    return () => {
      window.clearInterval(timer);
      active.current?.abort();
      active.current = null;
    };
  }, [update]);

  const sampled = stats?.sampled_at && new Date(stats.sampled_at);
  return (
    <>
      <header className="top">
        <div className="wrap top-inner">
          <div className="brand"><span className="brand-mark" aria-hidden="true" /><span>Syntrofic</span><span className="brand-rule" /><span className="brand-service">Image Service</span></div>
          <Button className="refresh" variant="secondary" onClick={update} isDisabled={status === "loading"}>
            {status === "loading" ? "更新中" : "立即刷新"}
          </Button>
        </div>
      </header>
      <main className="wrap">
        <section className="intro" aria-labelledby="page-title">
          <h1 id="page-title">图片服务</h1>
          <div className="intro-row">
            <p>全站图片存储与转换统计</p>
            <p className="live" role="status">
              <span className={`signal ${status}`} aria-hidden="true" />
              {status === "offline" ? "暂时无法更新" : "每分钟更新"}
              {sampled && <time dateTime={stats.sampled_at}>{clock.format(sampled)} 北京时间</time>}
            </p>
          </div>
        </section>
        <div className="metrics-grid">
          <Figure label="总存储占用" value={bytes(stats?.stored_bytes)} hint="长期图片与临时结果" />
          <Figure label="累计转换图片" value={count(stats?.completed_conversions, "张")} hint="成功生成的转换结果" />
          <Figure label="平均转换时长" value={duration(stats?.average_conversion_ms)}
            hint={stats && stats.average_conversion_ms == null ? "暂无已完成的转换样本" : "成功任务的处理耗时"} />
        </div>
        <div className="details-grid">
          <StorageBars stats={stats} />
          <section className="detail queue" aria-labelledby="queue-heading">
            <h2 id="queue-heading">转换队列</h2>
            <dl>
              <div><dt>正在处理</dt><dd>{count(stats?.running, "张").filter(Boolean).join(" ")}</dd></div>
              <div><dt>排队中</dt><dd>{count(stats?.queued, "张").filter(Boolean).join(" ")}</dd></div>
            </dl>
          </section>
        </div>
      </main>
    </>
  );
}

createRoot(document.getElementById("root")).render(
  <Theme theme={neutralTheme}>
    <Dashboard />
  </Theme>,
);
