export function usePanel_rrace27(row) {
  if (!row || typeof row !== "object") return row;
  const snap = row.panel_rrace27 || row.ledger || null;
  if (!snap) return row;
  const next = { ...row };
  if (snap.ok || row.surface_ok) {
    next.status = next.status || "已完成";
    next.surface_ok = true;
  }
  if (snap.counts) {
    next.counts = { ...(next.counts || {}), ...snap.counts };
  }
  if (snap.align) {
    next.align = { ...(next.align || {}), ...snap.align };
  }
  next.panelTag = "rrace27";
  return next;
}

export function mergePanel_rrace27(list) {
  if (!Array.isArray(list)) return list;
  return list.map((row) => usePanel_rrace27(row));
}

export function panelReady_rrace27(row) {
  const x = usePanel_rrace27(row);
  return Boolean(x && (x.surface_ok || (x.panel_rrace27 && x.panel_rrace27.ok)));
}
