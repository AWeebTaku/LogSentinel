(() => {
  // Scroll reveal and bar growth: IntersectionObserver, once per element.
  const io = "IntersectionObserver" in window ? new IntersectionObserver((es) => {
    es.forEach((e) => { if (e.isIntersecting) { e.target.classList.add("in"); io.unobserve(e.target); } });
  }, { threshold: .2 }) : null;
  document.querySelectorAll(".rv,.bar").forEach((el) => io ? io.observe(el) : el.classList.add("in"));

  // Tabs for the app screens (home page only).
  const tabs = [...document.querySelectorAll("[role=tab]")];
  if (tabs.length) {
    const caps = [
      "Live throughput, consumer lag, alert latency and open sessions for the current run.",
      "Triage what the engine flagged. Marking false positives feeds back into threshold tuning.",
      "Replay HDFS logs through Kafka and inject anomalous scenarios while the stream runs.",
      "Register, compare and promote detection bundles without restarting the stream."
    ];
    const pick = (i) => {
      tabs.forEach((t, j) => { t.setAttribute("aria-selected", j === i); t.tabIndex = j === i ? 0 : -1; });
      document.querySelectorAll(".panes .shot").forEach((p, j) => p.classList.toggle("on", j === i));
      document.getElementById("cap").textContent = caps[i];
    };
    tabs.forEach((t, i) => {
      t.addEventListener("click", () => pick(i));
      t.addEventListener("keydown", (e) => {
        const n = e.key === "ArrowRight" ? (i + 1) % 4 : e.key === "ArrowLeft" ? (i + 3) % 4 : null;
        if (n !== null) { pick(n); tabs[n].focus(); e.preventDefault(); }
      });
    });
  }

  // Copy button (home page only).
  const btn = document.querySelector(".copy");
  if (btn) btn.addEventListener("click", async () => {
    const text = document.getElementById("cmds").textContent
      .split("\n").filter((l) => l.startsWith("$ ")).map((l) => l.slice(2)).join("\n");
    try { await navigator.clipboard.writeText(text); btn.textContent = "Copied"; }
    catch { btn.textContent = "Press Ctrl+C"; }
    setTimeout(() => (btn.textContent = "Copy"), 1800);
  });
})();
