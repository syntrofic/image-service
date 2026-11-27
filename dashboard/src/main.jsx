import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { Activity, Clock3, Database, Images, ListOrdered } from "lucide-react";
import { Card } from "@astryxdesign/core/Card";
import { Heading } from "@astryxdesign/core/Heading";
import { Icon } from "@astryxdesign/core/Icon";
import { Text } from "@astryxdesign/core/Text";
import { Theme } from "@astryxdesign/core/theme";
import { neutralTheme } from "@astryxdesign/theme-neutral/built";
import "./style.css";

const number = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 2 });

function bytes(value) {
  if (value == null) return [null, "B"];
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return [value, units[unit]];
}

function duration(value) {
  return value >= 1000 ? [value / 1000, "s"] : [value, "ms"];
}

function usePolling(endpoint, interval) {
  const [value, setValue] = useState(null);

  useEffect(() => {
    let timer;
    const controller = new AbortController();

    async function refresh() {
      const timeout = AbortSignal.timeout(Math.max(interval, 2500));
      const signal = AbortSignal.any([controller.signal, timeout]);
      try {
        const response = await fetch(endpoint, { cache: "no-store", signal });
        if (!response.ok) throw new Error("Statistics unavailable");
        const next = await response.json();
        if (!controller.signal.aborted) setValue(next);
      } catch {
        if (!controller.signal.aborted && interval === 1000) setValue(null);
      } finally {
        if (!controller.signal.aborted) {
          // Ask just after a boundary so the server has a full previous second.
          timer = window.setTimeout(refresh, interval - (Date.now() % interval) + (interval === 1000 ? 50 : 0));
        }
      }
    }
    refresh();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [endpoint, interval]);

  return value;
}

function Metric({ label, icon, parts: [value, unit] }) {
  return (
    <div className="metric">
      <div className="metric-heading">
        <Heading level={2} weight="medium" className="metric-label">{label}</Heading>
        <span className="metric-icon" aria-hidden="true">
          <Icon icon={icon} size="md" />
        </span>
      </div>
      <Text as="p" display="block" className="metric-value" weight="semibold" hasTabularNumbers>
        {value == null ? "—" : number.format(value)}
        {value != null && <Text className="metric-unit" color="secondary"> {unit}</Text>}
      </Text>
    </div>
  );
}

function Summary() {
  const stats = usePolling("/stats.json", 60_000);
  return (
    <div className="summary">
      <Card padding={0} className="metric-card">
        <Metric label="总存储占用" icon={Database} parts={bytes(stats?.stored_bytes)} />
      </Card>
      <Card padding={0} className="metric-card">
        <Metric label="累计转换图片" icon={Images} parts={[stats?.completed_conversions, "张"]} />
      </Card>
      <Card padding={0} className="metric-card">
        <Metric label="平均转换时长" icon={Clock3} parts={duration(stats?.average_conversion_ms)} />
      </Card>
    </div>
  );
}

function Queue() {
  const activity = usePolling("/activity.json", 1000);
  return (
    <Card padding={0} className="metric-card queue">
      <Metric label="正在处理" icon={Activity} parts={[activity?.running, "张"]} />
      <Metric label="排队中" icon={ListOrdered} parts={[activity?.queued, "张"]} />
    </Card>
  );
}

function Dashboard() {
  return (
    <main className="status-page">
      <div className="dashboard">
        <header className="hero">
          <div className="hero-copy">
            <Heading level={1} type="display-1" weight="bold" className="hero-title">图片服务状态</Heading>
            <Text as="p" display="block" className="hero-description">这是 syntrofic 的统一图片处理与存储模块的状态界面。该模块用于syntrofic 所有项目的图片处理与存储</Text>
          </div>
          <div className="hero-art" aria-hidden="true">
            <div className="hero-image">
              <Icon icon={Images} size="lg" />
            </div>
          </div>
        </header>
        <Summary />
        <Queue />
      </div>
    </main>
  );
}

createRoot(document.getElementById("root")).render(
  <Theme theme={neutralTheme} mode="dark">
    <Dashboard />
  </Theme>,
);
