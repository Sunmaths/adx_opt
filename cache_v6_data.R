# ============================================================
#  V6 数据缓存脚本
#
#  只跑一次：读取 0620/0621/0622，聚合 cells，保存 RDS 缓存。
#  后续调参脚本 opt_v6_tune.R 直接加载缓存，不再重复读 CSV。
# ============================================================

library(data.table)
library(scales)

SEED        <- 2024
N_DSP_BINS  <- 5
N_SSP_BINS  <- 10
MIN_N_CELL  <- 50
MIN_SEG_N   <- 1000
SEG         <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

TRAIN_FILES   <- c("dt_0620.csv", "dt_0621.csv")
VALIDATION_FILE <- "dt_0622.csv"
CACHE_DIR     <- "output_all/optimization_v6/.cache"

dir.create(CACHE_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 辅助函数（与 opt_v6.R 保持一致）──────────────────────────

read_one_file <- function(path) {
  message("  Reading ", basename(path), " ...")
  raw_dt <- fread(path, sep = "|", header = FALSE, showProgress = FALSE)

  expected_cols <- c("request_id", "data_hour", "dsp_id", "adsolt_id",
                     "adsolt_type", "app_id", "ssp_bid", "dsp_bid",
                     "pkg_name", "os", "city_id", "brand", "bidfloor_ratio",
                     "fandian_ratio", "ssp_final_price", "dsp_final_price",
                     "if_ssp_cost", "if_dsp_cost", "dsp_bid_price", "label")

  if (ncol(raw_dt) == length(expected_cols) + 1L) {
    first_col <- raw_dt[[1]]
    if (is.numeric(first_col) || is.integer(first_col)) {
      dt <- raw_dt[, -1]
      setnames(dt, expected_cols)
      message("    检测到前导行号列，已自动跳过。")
    } else {
      stop(sprintf("%s: 首列非数字索引", path))
    }
  } else if (ncol(raw_dt) == length(expected_cols)) {
    dt <- raw_dt
    setnames(dt, expected_cols)
  } else {
    stop(sprintf("%s: 列数异常", path))
  }

  dt[, .(request_id, data_hour, dsp_id, pkg_name, os,
         ssp_bid, dsp_bid, fandian_ratio, label)]
}

preprocess <- function(dt, date_label) {
  dt[, win := (label == 1L)]
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, os_label := fcase(
    os == 1L, "Android",
    os == 2L, "iOS",
    default  = "Other"
  )]
  dt[, hour_group := fcase(
    data_hour %between% c(0,  6),  "夜间(0-6)",
    data_hour %between% c(7,  12), "上午(7-12)",
    data_hour %between% c(13, 18), "下午(13-18)",
    default                        = "晚间(19-23)"
  )]
  dt[, data_date := date_label]
  dt[!is.na(ssp_bid) & ssp_bid > 0 &
     !is.na(dsp_bid) & dsp_bid > 0 &
     !is.na(fandian_ratio) &
     !is.na(effective_revenue)]
}

beta_shrink <- function(wins, n, p0, k = 50) {
  (wins + p0 * k) / (n + k)
}

build_cells <- function(d, dsp_brks, p0_seg = NULL) {
  if (nrow(d) < MIN_SEG_N / 2) return(NULL)

  dsp_brks <- unique(dsp_brks)
  if (length(dsp_brks) < 2) return(NULL)
  d[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]
  d[, ssp_bin := {
    brks <- unique(quantile(ssp_bid, probs = seq(0, 1, 1 / N_SSP_BINS), na.rm = TRUE))
    if (length(brks) < 2) NA_integer_
    else as.integer(cut(ssp_bid, breaks = brks, include.lowest = TRUE, labels = FALSE))
  }, by = dsp_bin]

  p0 <- if (is.null(p0_seg)) mean(d$win) else p0_seg

  cells <- d[!is.na(dsp_bin) & !is.na(ssp_bin), .(
    n       = .N,
    wins    = sum(win),
    ssp_mid = as.numeric(median(ssp_bid)),
    dsp_lo  = min(dsp_bid),
    dsp_hi  = max(dsp_bid),
    eff_rev = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = .(dsp_bin, ssp_bin)][n >= MIN_N_CELL & !is.na(eff_rev)]
  if (nrow(cells) == 0) return(NULL)
  cells[, win_rate := beta_shrink(wins, n, p0)]
  cells[]
}

compute_day_cells <- function(dt_day, elastic_segs, seg_key_cols = SEG) {
  cells_list <- list()
  brks_list  <- list()
  for (i in seq_len(nrow(elastic_segs))) {
    seg_i <- elastic_segs[i]
    d <- dt_day[seg_i, on = seg_key_cols, nomatch = NULL]
    if (nrow(d) < MIN_SEG_N / 2) next
    dsp_brks <- unique(quantile(d$dsp_bid, probs = seq(0, 1, 1 / N_DSP_BINS), na.rm = TRUE))
    cells <- build_cells(d, dsp_brks, p0_seg = NULL)
    if (is.null(cells)) next
    cells[, (seg_key_cols) := as.list(seg_i[, ..seg_key_cols])]
    cells_list[[length(cells_list) + 1]] <- cells
    key_str <- do.call(paste, c(seg_i[, ..seg_key_cols], sep = "|"))
    brks_list[[key_str]] <- dsp_brks
  }
  list(
    cells = if (length(cells_list) > 0) rbindlist(cells_list, use.names = TRUE, fill = TRUE) else NULL,
    brks  = brks_list
  )
}

combine_brks <- function(brks_a, brks_b) {
  keys <- union(names(brks_a), names(brks_b))
  out <- list()
  for (k in keys) {
    a <- brks_a[[k]]
    b <- brks_b[[k]]
    if (is.null(a) && is.null(b)) next
    if (is.null(a)) { out[[k]] <- b; next }
    if (is.null(b)) { out[[k]] <- a; next }
    len <- min(length(a), length(b))
    merged <- unique(sort(c(a[seq_len(len)], b[seq_len(len)])))
    out[[k]] <- merged
  }
  out
}

# ── 读取训练/验证数据并聚合 ──────────────────────────────────

message("── 读取训练日 0620 ───────────────────────────────")
dt_0620 <- preprocess(read_one_file(TRAIN_FILES[1]), "0620")
setDT(dt_0620)
setkeyv(dt_0620, SEG)
message(sprintf("  0620 有效记录数: %s", comma(nrow(dt_0620))))

message("\n── Step 4: ssp_bid 自然变动检验 ──────────────────")
ssp_variation <- dt_0620[!is.na(ssp_bid) & ssp_bid > 0, .(
  n_total  = .N,
  win_rate = mean(win),
  ssp_cv   = sd(ssp_bid) / mean(ssp_bid),
  p90_p10  = quantile(ssp_bid, 0.90) / quantile(ssp_bid, 0.10)
), by = SEG][n_total >= MIN_SEG_N][order(-ssp_cv)]

elastic_segs <- ssp_variation[ssp_cv > 0.15 & p90_p10 > 1.5]
message(sprintf("  总流量段: %d，变动充分（CV>0.15）: %d",
                nrow(ssp_variation), nrow(elastic_segs)))

res_0620 <- compute_day_cells(dt_0620, elastic_segs)
cells_0620 <- res_0620$cells
brks_0620  <- res_0620$brks
rm(dt_0620, res_0620); gc(verbose = FALSE)

message("\n── 读取训练日 0621 ───────────────────────────────")
dt_0621 <- preprocess(read_one_file(TRAIN_FILES[2]), "0621")
setDT(dt_0621)
setkeyv(dt_0621, SEG)
message(sprintf("  0621 有效记录数: %s", comma(nrow(dt_0621))))

res_0621 <- compute_day_cells(dt_0621, elastic_segs)
cells_0621 <- res_0621$cells
brks_0621  <- res_0621$brks
rm(dt_0621, res_0621); gc(verbose = FALSE)

if (is.null(cells_0620) || is.null(cells_0621)) {
  stop("训练日 cells 聚合失败")
}

all_cells <- rbindlist(list(cells_0620, cells_0621), use.names = TRUE, fill = TRUE)
all_cells <- all_cells[, .(
  n       = sum(n),
  wins    = sum(wins),
  ssp_mid = weighted.mean(ssp_mid, n),
  eff_rev = weighted.mean(eff_rev, n)
), by = c(SEG, "dsp_bin", "ssp_bin")]

seg_dsp_brks <- combine_brks(brks_0620, brks_0621)
p_global <- all_cells[, sum(wins) / sum(n)]

message(sprintf("  0620 cells: %s", comma(nrow(cells_0620))))
message(sprintf("  0621 cells: %s", comma(nrow(cells_0621))))
message(sprintf("  合并后 cells: %s", comma(nrow(all_cells))))

message("\n── 读取验证日 0622 ───────────────────────────────")
dt_val <- preprocess(read_one_file(VALIDATION_FILE), "0622")
setDT(dt_val)
setkeyv(dt_val, SEG)
message(sprintf("  验证日总有效记录数: %s", comma(nrow(dt_val))))

# ── 保存缓存 ────────────────────────────────────────────────
cache_path <- file.path(CACHE_DIR, "v6_data_cache.rds")
saveRDS(list(
  dt_val       = dt_val,
  all_cells    = all_cells,
  cells_0620   = cells_0620,
  cells_0621   = cells_0621,
  seg_dsp_brks = seg_dsp_brks,
  elastic_segs = elastic_segs,
  p_global     = p_global,
  SEG          = SEG,
  N_DSP_BINS   = N_DSP_BINS,
  N_SSP_BINS   = N_SSP_BINS,
  MIN_N_CELL   = MIN_N_CELL,
  MIN_SEG_N    = MIN_SEG_N,
  SEED         = SEED
), cache_path, compress = FALSE)

message(sprintf("\n✅ 缓存已保存 → %s", cache_path))
