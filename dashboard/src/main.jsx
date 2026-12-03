import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { Card } from "@astryxdesign/core/Card";
import { Heading } from "@astryxdesign/core/Heading";
import { Stack } from "@astryxdesign/core/Stack";
import { Text } from "@astryxdesign/core/Text";
import { Theme } from "@astryxdesign/core/theme";
import { neutralTheme } from "@astryxdesign/theme-neutral/built";
import "./style.css";

const number = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 2 });

function bytes(value) {
  if (value == null) return ["—"];
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return [number.format(value), units[unit]];
}

function duration(value) {
  if (value == null) return ["—"];
  return value >= 1000 ? [number.format(value / 1000), "s"] : [number.format(value), "ms"];
}

function count(value) {
  return value == null ? ["—"] : [number.format(value), "张"];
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

function Metric({ label, value: [amount, unit] }) {
  return (
    <>
      <Heading level={2} className="metric-label">{label}</Heading>
      <Text as="p" display="block" hasTabularNumbers className="figure">
        {amount}
        {unit && <Text className="figure-unit"> {unit}</Text>}
      </Text>
    </>
  );
}

function Summary() {
  const stats = usePolling("/stats.json", 60_000);
  return (
    <div className="metric-grid summary">
      <Card padding={0} className="metric storage">
        <Metric label="临时结果缓存" value={bytes(stats?.stored_bytes)} />
      </Card>
      <Card padding={0} className="metric">
        <Metric label="累计转换图片" value={count(stats?.completed_conversions)} />
      </Card>
      <Card padding={0} className="metric">
        <Metric label="平均转换时长" value={duration(stats?.average_conversion_ms)} />
      </Card>
    </div>
  );
}

function Queue() {
  const activity = usePolling("/activity.json", 1000);
  return (
    <Card padding={0} className="queue">
      <Stack gap={2} className="queue-metric">
        <Metric label="正在处理" value={count(activity?.running)} />
      </Stack>
      <Stack gap={2} className="queue-metric">
        <Metric label="排队中" value={count(activity?.queued)} />
      </Stack>
    </Card>
  );
}

function Dashboard() {
  return (
    <main className="dashboard">
      <header className="intro">
        <Heading level={1} className="page-title">图片服务状态</Heading>
        <Text as="p" display="block" className="description">这是 Syntrofic 统一图片处理模块的状态界面。原图存放在 S3 兼容存储中，本模块只负责取回、转换和短期缓存结果。</Text>
      </header>
      <Summary />
      <Queue />
    </main>
  );
}

createRoot(document.getElementById("root")).render(
  <Theme theme={neutralTheme} mode="light">
    <Dashboard />
  </Theme>,
);
