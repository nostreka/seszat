export function matchesIfNoneMatch(
  ifNoneMatch: string | undefined,
  etag: string | undefined,
): boolean {
  if (ifNoneMatch === undefined || etag === undefined) return false;
  const target = etag.trim().replace(/^W\//i, "");
  if (target.length === 0) return false;
  if (ifNoneMatch.trim() === "*") return true;
  for (const [, tag] of ifNoneMatch.matchAll(/(?:^|,)[ \t]*(?:W\/)?("[^"]*")[ \t]*(?=,|$)/gi)) {
    if (tag === target) return true;
  }
  return false;
}

export function weakFileEtag(size: bigint, mtimeMs: bigint | number, prefix = ""): string {
  const mtimeHex = (typeof mtimeMs === "bigint" ? mtimeMs : Math.trunc(mtimeMs)).toString(16);
  return `W/"${prefix}${size.toString(16)}-${mtimeHex}"`;
}
