// Inductive invariant for AckedSurvivesCrash in small.qnt.
module small_ind {
  import small.* from "./small"

  pure val V = 0.to(MAXW)
  val TypeOK = all {
    wc.in(setOfMaps(WS, V)), wd.in(setOfMaps(WS, V)), wdirty.in(WS.powerset()), wtcut.in(Set(0, 1, NOCUT)),
    dc.in(setOfMaps(PAGES, TXNS0)), dd.in(setOfMaps(PAGES, TXNS0)), ddirty.in(PAGES.powerset()),
    mx.in(0.to(MAXF)), nb.in(0.to(MAXF)), winit.in(Set(true, false)), hgen.in(1.to(MAXG)),
    lockw.in(Set("none", "w", "c")),
    wph.in(Set("idle", "hdr", "hdr_sync", "append", "sync")), wtxn.in(TXNS0),
    cph.in(Set("idle", "syncwal", "backfill", "determine", "syncdb", "publish", "restart", "trunc", "truncsync", "final")),
    cmode.in(Set("P", "R", "T")), cmin.in(0.to(MAXF + 1)), cmax.in(0.to(MAXF)),
    nw.in(0.to(MAXW)), fpage.in(setOfMaps(WIDS0, 0.to(2))), ftxn.in(setOfMaps(WIDS0, TXNS0)),
    fcommit.in(setOfMaps(WIDS0, Set(true, false))), fgen.in(setOfMaps(WIDS0, 0.to(MAXG))),
    fprev.in(setOfMaps(WIDS0, (-1).to(MAXW))),
    ntxn.in(TXNS0), ngen.in(1.to(MAXG)), tpages.in(setOfMaps(TXNS0, PAGES.powerset())),
    acked.in(1.to(MAXT).powerset()), lost.in(Set(true, false)),
  }

  // ---- ghost frames ----
  val F0 = fpage.get(0) == 0 and fcommit.get(0) == false and fgen.get(0) == 0
  val F1 = 1.to(MAXW).forall(w =>
    if (w > nw) fgen.get(w) == 0 and fcommit.get(w) == false and fpage.get(w) == 0
    else all { fgen.get(w) >= 1, fgen.get(w) <= ngen, PAGES.contains(fpage.get(w)),
               ftxn.get(w) >= 1, ftxn.get(w) <= ntxn, fprev.get(w) >= 0, fprev.get(w) < w })
  // Newer frames have equal or larger txns.
  val F2 = 2.to(MAXW).forall(w => w > nw or ftxn.get(w - 1) <= ftxn.get(w))
  // The writer owns the newest txn, which is not acked.
  val F3 = all {
    acked.forall(t => t <= ntxn), hgen <= ngen,
    1.to(MAXT).forall(t => t > ntxn or tpages.get(t) != Set()),
    wph != "idle" implies (wtxn == ntxn and wtxn >= 1 and lockw == "w" and not(acked.contains(wtxn))),
    lockw == "w" implies wph != "idle",
    lockw == "c" implies Set("syncwal", "backfill", "determine", "syncdb", "publish", "restart", "trunc", "truncsync", "final").contains(cph) and cmode != "P",
    cph != "idle" and cmode != "P" implies lockw == "c",
    // Frames of the writer's txn are newer than any acked txn.
    acked.forall(t => t < ntxn or wph == "idle" or t != ntxn),
  }

  // ---- WAL slot values ----
  val G0 = WS.forall(k => if (k == 0) wc.get(k) <= ngen and wd.get(k) <= ngen
                          else wc.get(k) <= nw and wd.get(k) <= nw)

  // ---- in-memory WAL state ----
  val W1 = all {
    nb <= mx,
    winit implies (wc.get(0) == hgen and wd.get(0) == hgen and not(wdirty.contains(0)) and wtcut == NOCUT),
    not(winit) implies (mx == 0 and nb == 0),
    not(winit) implies 1.to(MAXW).forall(w => w > nw or fgen.get(w) != hgen),
    Set("append", "sync").contains(wph) implies winit,
  }
  // Frames 1..mx are on disk, whole, chained, of generation hgen, and frame mx is a commit.
  val W2 = all {
    1.to(MAXF).forall(f => f > mx or all {
      not(wdirty.contains(2 * f)), not(wdirty.contains(2 * f + 1)),
      wc.get(2 * f) == wd.get(2 * f), wc.get(2 * f + 1) == wd.get(2 * f + 1),
      valid(wc, hgen, f),
    }),
    mx == 0 or fcommit.get(wc.get(2 * mx)),
  }
  // The checkpoint range stays inside the WAL.
  // A Passive checkpoint does not hold the writer lock, so a writer can restart the log under it.
  val W3 = all {
    cph != "idle" implies (cmin >= 1 and cmin <= cmax + 1),
    (cmode != "P" and Set("syncwal", "backfill", "determine", "syncdb", "publish").contains(cph)) implies (cmax <= mx and cmin <= nb + 1),
  }

  // ---- coverage in memory ----
  def db_ok(t: int, p: int): bool =
    dd.get(p) >= t and (not(ddirty.contains(p)) or dc.get(p) >= t)
  def no_old(t: int, p: int, h: int): bool =
    1.to(MAXW).forall(w => w > nw or fgen.get(w) != h or fpage.get(w) != p or ftxn.get(w) >= t)
  def in_wal(t: int, p: int): bool =
    1.to(MAXF).exists(f => f <= mx and fpage.get(wc.get(2 * f)) == p and ftxn.get(wc.get(2 * f)) >= t)
  val WCov = acked.forall(t => tpages.get(t).forall(p =>
    (winit and in_wal(t, p)) or (db_ok(t, p) and no_old(t, p, hgen))))

  // ---- coverage over crash outcomes ----
  def det(k: int): bool = in_cut(k) or not(wdirty.contains(k)) or wc.get(k) == wd.get(k)
  def dv(k: int, tr: bool): int = if (in_cut(k) and tr) 0 else wd.get(k)
  def cv(k: int, tr: bool): Set[int] = if (det(k)) Set(dv(k, tr)) else Set(wc.get(k), wd.get(k))
  def wid_d(f: int, tr: bool): int = dv(2 * f, tr)
  def chain_ok(c: int, tr: bool, h: int): bool =
    fcommit.get(wid_d(c, tr)) and 1.to(MAXF).forall(g => g > c or all {
      det(2 * g), det(2 * g + 1),
      wid_d(g, tr) != 0, wid_d(g, tr) == dv(2 * g + 1, tr),
      fgen.get(wid_d(g, tr)) == h,
      fprev.get(wid_d(g, tr)) == (if (g == 1) 0 else wid_d(g - 1, tr)),
    })
  def wal_cover(t: int, p: int, tr: bool, h: int): bool =
    1.to(MAXF).exists(c => chain_ok(c, tr, h) and
      1.to(MAXF).exists(f => f <= c and fpage.get(wid_d(f, tr)) == p and ftxn.get(wid_d(f, tr)) >= t))
  def db_cover(t: int, p: int, h: int): bool = db_ok(t, p) and no_old(t, p, h)
  val Cover = acked.forall(t => tpages.get(t).forall(p =>
    Set(true, false).forall(tr => cv(0, tr).forall(h => wal_cover(t, p, tr, h) or db_cover(t, p, h)))))

  val NotLost = not(lost)
  val IndS = NotLost and F0 and F1 and F2 and F3 and G0 and W1 and W2 and W3 and WCov and Cover
  val Ind = TypeOK and NotLost and F0 and F1 and F2 and F3 and G0 and W1 and W2 and W3 and WCov and Cover
}
