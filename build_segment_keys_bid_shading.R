# ============================================================
#  构建 model-based bid shading 的 serving 骨架与价格支撑统计（M0）
#
#  输入：
#    skeleton_raw.csv     — query_skeleton_raw.R 输出的逐请求窄表
#                           （dsp_id,os_label,pkg_name,hour_group,fandian_ratio,
#                             dsp_bid,ssp_bid,bidfloor_ratio,label,data_date）
#    coverage_train.csv   — query_hive_coverage.R 输出的 (segment × ssp_bid_round) cell 表
#                           （dsp_id,...,ssp_bid_round,n_requests,n_wins,
#                             sum_effective_revenue,sample_rate,gen="int"）
#
#  输出：
#    segment_keys_master_bid_shading_dsp<dsp>.csv — serving 骨架
#      dsp_id,os_label,pkg_name,hour_group,fandian_ratio,
#      dsp_lo,dsp_hi,dsp_med,cur_ssp,bf_med,eff_rev_rep,n_616,sparse_flag
#    segment_price_support.csv — 每 segment 的观测价格支撑（trust region 输入）
#    key_coverage_report.csv   — D-1 请求对骨架的命中率（M0 门禁：≥99%）
#
#  用法：
#    Rscript build_segment_keys_bid_shading.R [skeleton_raw] [coverage_train] [output_dir] [dsp_id]
#
#  默认：
#    skeleton_raw    = output_all/optimization_v6_bid_shading_dsp616/cache/skeleton_raw.csv
#    coverage_train  = output_all/optimization_v6_bid_shading_dsp616/coverage_train.csv
#    output_dir      = output_all/optimization_v6_bid_shading_dsp616
#    dsp_id          = 616
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
SKELETON_RAW   <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_bid_shading_dsp616/cache/skeleton_raw.csv"
COVERAGE_TRAIN <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_bid_shading_dsp616/coverage_train.csv"
OUTPUT_DIR     <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_bid_shading_dsp616"
DSP_ID         <- if (length(args) >= 4) as.integer(args[4]) else 616L

N_TIERS    <- as.integer(Sys.getenv("SKELETON_N_TIERS", "15"))
MIN_TIER_N <- as.integer(Sys.getenv("SKELETON_MIN_TIER_N", "30"))
SUPPORT_MIN_SEG_N <- as.integer(Sys.getenv("SKELETON_SUPPORT_MIN_SEG_N", "50"))  # 稀疏 segment 判定阈值

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 工具：请求加权分位数 ──────────────────────────────────
wqs <- function(x, w, probs) {
  o <- order(x)
  xs <- x[o]
  cs <- cumsum(w[o])
  total <- cs[length(cs)]
  if (!is.finite(total) || total <= 0) return(rep(NA_real_, length(probs)))
  idx <- vapply(probs * total, function(t) which(cs >= t)[1], integer(1))
  xs[idx]
}

# ── 工具：tier 切分 + 小 tier 合并 ─────────────────────────
merge_small_tiers <- function(cnt, min_n) {
  # cnt: data.table(tier:int, n:int) 按 tier 升序
  # 返回 data.table(tier, merged_tier)，覆盖全部输入 tier（被并 tier 映射到归属组）
  if (nrow(cnt) <= 1) return(cnt[, .(tier, merged_tier = 1L)])
  tiers_all <- cnt$tier
  group <- setNames(tiers_all, as.character(tiers_all))  # 每 tier 当前归属组代表
  while (min(cnt$n) < min_n && nrow(cnt) > 1) {
    idx <- which.min(cnt$n)
    if (idx == 1) {
      tgt <- 2L
    } else if (idx == nrow(cnt)) {
      tgt <- idx - 1L
    } else {
      tgt <- if (cnt$n[idx - 1] <= cnt$n[idx + 1]) idx - 1L else idx + 1L
    }
    # 被并 tier 的全部成员（含此前并入它的）改归属到目标 tier 代表
    group[group == cnt$tier[idx]] <- cnt$tier[tgt]
    cnt$n[tgt] <- cnt$n[tgt] + cnt$n[idx]
    cnt <- cnt[-idx]
  }
  cnt[, merged_tier := seq_len(.N)]
  rep_to_mt <- setNames(cnt$merged_tier, as.character(cnt$tier))
  data.table(tier = tiers_all,
             merged_tier = unname(rep_to_mt[as.character(group[as.character(tiers_all)])]))
}

assign_tier <- function(dsp_vec, min_n, n_tiers) {
  tiers <- ceiling(n_tiers * frank(dsp_vec, ties.method = "first") / length(dsp_vec))
  tb <- table(tiers)
  cnt <- data.table(tier = as.integer(names(tb)), n = as.integer(tb))
  setorder(cnt, tier)
  map <- merge_small_tiers(cnt, min_n)
  merged <- map$merged_tier[match(tiers, map$tier)]
  if (anyNA(merged)) stop("assign_tier: 存在未映射的 tier（合并映射不完整）")
  merged
}

# ── 读取骨架原始数据 ──────────────────────────────────────
message("读取 skeleton raw ...")
raw <- fread(SKELETON_RAW, encoding = "UTF-8")
required <- c(seg_cols, "dsp_bid", "ssp_bid", "bidfloor_ratio", "label", "data_date")
if (!all(required %in% names(raw))) {
  stop(sprintf("skeleton raw 缺少列: %s", paste(setdiff(required, names(raw)), collapse = ", ")))
}
raw <- raw[dsp_id == DSP_ID & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(ssp_bid) & ssp_bid > 0]
message(sprintf("骨架窗口 %d 行（dsp %d）", nrow(raw), DSP_ID))
if (nrow(raw) == 0) {
  stop(sprintf("skeleton raw 中 dsp_id=%d 无有效数据行——该 dsp 在目标分区无流量，请检查 dsp_id / 分区 / real_dsp_id 口径", DSP_ID))
}

# ── 每 segment 切 15 tier，合并小 tier ─────────────────────
message("切分 dsp_bid tier 并合并小 tier ...")
raw[, tier := assign_tier(dsp_bid, MIN_TIER_N, N_TIERS), by = seg_cols]
raw[, seg_n := .N, by = seg_cols]
raw[, sparse_flag := ifelse(seg_n < MIN_TIER_N, 1L, 0L)]

# tier 边界（不相交、有序、共享边界；首尾扩展至 segment min/max，杜绝 -2/-3 歧义）
tier_bounds <- raw[sparse_flag == 0, .(
  dsp_lo = min(dsp_bid),
  dsp_hi = max(dsp_bid)
), by = c(seg_cols, "tier")]
setorderv(tier_bounds, c(seg_cols, "tier"))
tier_bounds[, dsp_lo := shift(dsp_hi, fill = dsp_lo[1]), by = seg_cols]

# tier 统计（含 tier 级价格支撑分位数与 city/brand 众数，供定价 trust region / 代表特征）
mode_val <- function(x) {
  x <- x[!is.na(x) & x != ""]
  if (length(x) == 0) return(NA_character_)
  names(which.max(table(x)))
}
tier_stats <- raw[sparse_flag == 0, .(
  n_616   = as.integer(.N),
  dsp_med = as.double(median(dsp_bid)),
  cur_ssp = as.double(median(ssp_bid)),
  ssp_q05_t = as.double(quantile(ssp_bid, 0.05, na.rm = TRUE)),
  ssp_q50_t = as.double(quantile(ssp_bid, 0.50, na.rm = TRUE)),
  ssp_q95_t = as.double(quantile(ssp_bid, 0.95, na.rm = TRUE)),
  bf_med  = as.double(median(bidfloor_ratio, na.rm = TRUE)),
  city_mode = if ("city_id" %in% names(raw)) mode_val(city_id) else NA_character_,
  brand_mode = if ("brand" %in% names(raw)) mode_val(brand) else NA_character_
), by = c(seg_cols, "tier")]

skeleton <- merge(tier_bounds, tier_stats, by = c(seg_cols, "tier"), all.x = TRUE)
skeleton[, eff_rev_rep := dsp_med * (1 - fandian_ratio)]
skeleton[, sparse_flag := 0L]
setorderv(skeleton, c(seg_cols, "dsp_lo"))
skeleton[, tier := NULL]

message(sprintf("骨架: %d segments × 最多 %d tiers = %d keys",
                uniqueN(skeleton[, ..seg_cols]), N_TIERS, nrow(skeleton)))

# ── 价格支撑（来自 coverage_train）─────────────────────────
message("读取 coverage train ...")
cov <- fread(COVERAGE_TRAIN, encoding = "UTF-8")
if (!all(c(seg_cols, "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue") %in% names(cov))) {
  stop("coverage_train 缺少必需列")
}
for (col in c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue")) {
  cov[, (col) := as.numeric(get(col))]
}
cov <- cov[!is.na(ssp_bid_round) & !is.na(n_requests) & !is.na(n_wins)]
cov[, ssp_bid_round := round(ssp_bid_round)]  # 新旧 key 格式统一为整数
cov <- cov[, .(n_requests = sum(n_requests, na.rm = TRUE),
               n_wins = sum(n_wins, na.rm = TRUE),
               sum_effective_revenue = sum(sum_effective_revenue, na.rm = TRUE)),
           by = c(seg_cols, "ssp_bid_round")]
if (nrow(cov) == 0) {
  stop(sprintf("coverage_train 中 dsp_id=%d 无有效数据行——该 dsp 在训练窗分区无流量，请检查 dsp_id / 分区 / real_dsp_id 口径", DSP_ID))
}

supp_by <- function(by_cols) {
  cov[, .(
    n_requests   = sum(n_requests),
    n_wins       = sum(n_wins),
    n_unique_ssp = uniqueN(ssp_bid_round),
    ssp_min      = min(ssp_bid_round),
    ssp_max      = max(ssp_bid_round),
    q05          = wqs(ssp_bid_round, n_requests, 0.05)[1],
    q25          = wqs(ssp_bid_round, n_requests, 0.25)[1],
    q50          = wqs(ssp_bid_round, n_requests, 0.50)[1],
    q75          = wqs(ssp_bid_round, n_requests, 0.75)[1],
    q95          = wqs(ssp_bid_round, n_requests, 0.95)[1],
    sum_eff_rev  = sum(sum_effective_revenue)
  ), by = by_cols]
}

# L0 = 完整 segment；L1 = 去 fandian_ratio；L2 = 再去 hour_group；L3 = 再去 pkg_name；L4 = global(dsp)
supp_l0 <- supp_by(seg_cols)
supp_l1 <- supp_by(c("dsp_id", "os_label", "pkg_name", "hour_group"))
supp_l2 <- supp_by(c("dsp_id", "os_label", "pkg_name"))
supp_l3 <- supp_by(c("dsp_id", "os_label"))
supp_l4 <- supp_by("dsp_id")

finish_supp <- function(s) {
  s[, V := sum_eff_rev / pmax(n_wins, 1)]
  s[, V := ifelse(is.finite(V) & V > 0, V, NA_real_)]
  s[, wr_seg := n_wins / pmax(n_requests, 1)]
  s[, coverage_ratio := pmin((ssp_max - ssp_min) / pmax(V, 1), 1.0)]
  s[, coverage_class := fcase(
    n_unique_ssp >= 8 & coverage_ratio >= 0.60, "sufficient",
    n_unique_ssp >= 4 & coverage_ratio >= 0.30, "moderate",
    default = "insufficient"
  )]
  s[]
}
supp_l0 <- finish_supp(supp_l0)
supp_l1 <- finish_supp(supp_l1)
supp_l2 <- finish_supp(supp_l2)
supp_l3 <- finish_supp(supp_l3)
supp_l4 <- finish_supp(supp_l4)

# ── 支撑表：自身支撑优先，稀疏 segment 按层级收缩 ──────────
all_segs <- unique(raw[, ..seg_cols])
support <- merge(all_segs, supp_l0, by = seg_cols, all.x = TRUE)
stat_cols <- setdiff(names(supp_l0), seg_cols)
sparse <- support[is.na(n_requests) | n_requests < SUPPORT_MIN_SEG_N]

if (nrow(sparse) > 0) {
  message(sprintf("稀疏 segment %d 个，向父级收缩 ...", nrow(sparse)))
  layers <- list(
    list(supp = supp_l1, by = c("dsp_id", "os_label", "pkg_name", "hour_group"), tag = "parent1", min_n = SUPPORT_MIN_SEG_N),
    list(supp = supp_l2, by = c("dsp_id", "os_label", "pkg_name"),           tag = "parent2", min_n = SUPPORT_MIN_SEG_N),
    list(supp = supp_l3, by = c("dsp_id", "os_label"),                        tag = "parent3", min_n = SUPPORT_MIN_SEG_N),
    list(supp = supp_l4, by = "dsp_id",                                       tag = "parent4", min_n = 1L)
  )
  remaining <- sparse[, ..seg_cols]
  fallback <- NULL
  for (lyr in layers) {
    if (nrow(remaining) == 0) break
    m <- merge(remaining, lyr$supp, by = lyr$by, all.x = TRUE)
    m <- m[, c(seg_cols, stat_cols), with = FALSE]
    m[, support_source := lyr$tag]
    ok <- m[!is.na(n_requests) & n_requests >= lyr$min_n]
    if (nrow(ok) > 0) fallback <- rbind(fallback, ok)
    remaining <- remaining[!ok, on = seg_cols]
  }
  support[, support_source := "seg"]
  if (!is.null(fallback)) {
    support <- merge(support, fallback, by = seg_cols, all.x = TRUE, suffixes = c("", ".fb"))
    for (col in stat_cols) {
      fb_col <- paste0(col, ".fb")
      support[!is.na(get(fb_col)), (col) := get(fb_col)]
      support[, (fb_col) := NULL]
    }
    support[!is.na(support_source.fb), support_source := support_source.fb]
    support[, support_source.fb := NULL]
  }
} else {
  support[, support_source := "seg"]
}
support[is.na(support_source), support_source := "seg"]
support[, support_n := n_requests]

message("=== 支撑来源分布 ===")
print(support[, .N, by = support_source])

# ── key 覆盖率报告（D-1 请求 → 骨架映射）──────────────────
message("计算 D-1 key 覆盖率 ...")
d1 <- raw[data_date == max(data_date)]
total_d1 <- nrow(d1)
skel_segs <- unique(skeleton[, ..seg_cols])
setkeyv(skel_segs, seg_cols)
d1_seg <- unique(d1[, ..seg_cols])
d1_seg[, in_skeleton := FALSE]
d1_seg[skel_segs, on = seg_cols, in_skeleton := TRUE]
d1 <- merge(d1, d1_seg, by = seg_cols, all.x = TRUE)

mapped <- d1[in_skeleton == TRUE]
report <- data.table(
  total_d1_requests   = total_d1,
  mapped_requests     = nrow(mapped),
  mapped_pct          = round(100 * nrow(mapped) / pmax(total_d1, 1), 2),
  unmapped_pct        = round(100 * (total_d1 - nrow(mapped)) / pmax(total_d1, 1), 2),
  n_skeleton_segments = uniqueN(skeleton[, ..seg_cols]),
  n_sparse_segments   = uniqueN(raw[sparse_flag == 1, ..seg_cols]),
  gate_coverage_99    = ifelse(nrow(mapped) / pmax(total_d1, 1) >= 0.99, "PASS", "FAIL")
)
fwrite(report, file.path(OUTPUT_DIR, "key_coverage_report.csv"), row.names = FALSE)
message("=== D-1 key 覆盖率 ===")
print(report, row.names = FALSE)

# ── 输出 ──────────────────────────────────────────────────
fwrite(skeleton, file.path(OUTPUT_DIR, sprintf("segment_keys_master_bid_shading_dsp%d.csv", DSP_ID)),
       row.names = FALSE)
support_out <- support[, c(seg_cols, "n_requests", "n_wins", "wr_seg", "V",
                           "n_unique_ssp", "ssp_min", "ssp_max",
                           "q05", "q25", "q50", "q75", "q95",
                           "coverage_ratio", "coverage_class", "support_source"), with = FALSE]
fwrite(support_out, file.path(OUTPUT_DIR, "segment_price_support.csv"), row.names = FALSE)

message(sprintf("输出目录: %s", OUTPUT_DIR))
message("✅ 完成")
