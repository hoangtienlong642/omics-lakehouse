"""Dashboards as code (Task 17): writes the Superset import bundle superset/export/ (YAML, the
format Superset itself exports) from the chart definitions below. Dataset columns are read from
Trino; every UUID is derived from a name (uuid5), so the bundle is reproducible and diffable.

    python -m superset.build_bundle         # make superset-bundle  (then make superset-bootstrap)

Three dashboards (scope decision 2026-11-29), each chart answering a business question (BQ):
  data-health    BQ-01, BQ-02   cohort size, exclusions and why, loads and quality gate per project
  cohort-batch   BQ-03, BQ-04   PCA, batch variables vs cancer type, site effect inside a cancer type
  models-genes   BQ-06..BQ-11   models vs baseline, leave-TSS-out, confusions, markers, stable genes
"""
import json
import shutil
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "export"
NS = uuid.UUID("6f1c0c7e-0b7a-4c55-9b0e-1b6a5c3d2e01")
DATABASE = "Lakehouse (Trino Gold)"
# every chart about ONE model uses the same run, and says so in its title: the best balanced accuracy (full tier,
# so `make experiment-full` must have run)
REPORTED_RUN = "logreg-anova_l1-patient-s42"
REPORTED = "(logreg + ANOVA-L1)"
CANCER_TYPE_FILTER = {"data-health": "mart_cohort_overview", "cohort-batch": "mart_batch_effect",
                      "models-genes": "mart_model_class_metrics", "cancer-types": "mart_cancer_type",
                      "decision-support": "mart_decision_class_trust"}   # dataset the filter lists its values from
CERTIFIED_BY = "Nhóm nền tảng dữ liệu (dbt Gold, đã kiểm thử)"

PROJECT_SHORT = "project_short"
PROJECT_TEXT = ("scope", "strongest_for_project", "top_confused_with")   # text columns that hold project ids

DATASETS = {   # table -> what it answers (certification details, shown in the UI)
    "mart_cancer_type": "Danh mục: mã project TCGA và tên loại ung thư tiếng Việt (chưa được chuyên gia y khoa rà)",
    "mart_data_health": "BQ-02: lần nạp Bronze hiện hành theo project và loại dữ liệu, kèm kết quả cổng chất lượng",
    "mart_cohort_overview": "BQ-01: số mẫu vào, số mẫu giữ, lý do loại, theo loại ung thư",
    "mart_batch_effect": "BQ-03: toạ độ PCA của tập mẫu huấn luyện và các biến để tô màu",
    "mart_batch_confounding": "BQ-04: Cramér's V (đã hiệu chỉnh) giữa từng biến batch và loại ung thư",
    "mart_model_confusion": "BQ-10: loại ung thư nào bị nhầm thành loại nào",
    "mart_pc_association": "BQ-03: phần biến thiên của mỗi thành phần chính do từng biến giải thích",
    "mart_model_metrics": "BQ-09/BQ-11: mỗi lần chạy mô hình một dòng, so với baseline và leave-TSS-out",
    "mart_model_class_metrics": "BQ-09: precision, recall, F1 theo loại ung thư và lần chạy",
    "mart_model_by_sample_type": "Độ đúng theo loại mẫu",
    "mart_feature_stability": "BQ-07: mỗi gene được chọn bao nhiêu lần qua các fold",
    "mart_feature_importance": "BQ-06/BQ-08: gene quyết định từng loại, có đánh dấu marker đã biết",
    "mart_marker_recovery": "BQ-08: marker mô đã biết xuất hiện trong nhóm gene đứng đầu mỗi loại",
    "mart_decision_threshold": "Quyết định: tự nhận kết quả hay rà tay ở từng ngưỡng tin cậy",
    "mart_decision_class_trust": "Quyết định: loại ung thư nào dùng được kết quả dự đoán",
    "mart_decision_data_actions": "Quyết định: dữ liệu nào cần xử lý, theo project",
    "mart_decision_gene_shortlist": "Quyết định: gene ổn định, trong hoặc ngoài danh sách marker tham chiếu",
}

# Vietnamese column headers (one place: a column means the same thing in every mart)
LABELS = {
    "project_id": "Loại ung thư", "source_release": "Bản phát hành", "last_loaded_at": "Nạp lúc",
    "last_load_rows": "Số dòng nạp", "last_load_quarantined": "Số dòng cách ly", "n_failed_loads": "Số lần lỗi",
    "last_gate_at": "Kiểm lúc", "sample_id": "Mã mẫu", "cramers_v": "Cramér's V", "n_batch_levels": "Số giá trị",
    "pct_batch_levels_in_one_label": "Tỷ lệ giá trị chỉ thuộc một loại", "n": "Số mẫu", "component": "Thành phần chính",
    "scope": "Phạm vi", "run_name": "Lần chạy", "n_samples": "Số mẫu", "balanced_accuracy": "Độ chính xác cân bằng",
    "macro_f1": "F1 trung bình các loại", "roc_auc_ovr": "ROC-AUC", "lift_over_baseline": "Hơn baseline",
    "balanced_accuracy_multi_site": "Cân bằng (loại có từ 2 nơi lấy mẫu)",
    "drop_under_leave_tss_out_multi_site": "Mức sụt khi giấu nơi lấy mẫu", "stability_jaccard": "Độ ổn định gene",
    "created_at": "Chạy lúc", "predicted_project": "Mô hình đoán", "true_project": "Loại thật",
    "n_markers": "Số marker đã biết", "n_found": "Số marker tìm thấy", "markers_found": "Marker tìm thấy",
    "best_rank": "Hạng cao nhất", "hgnc_symbol": "Gene", "rank": "Hạng", "importance": "Mức đóng góp",
    "threshold_label": "Ngưỡng tin cậy", "n_auto": "Số mẫu tự nhận", "errors_auto": "Lỗi lọt qua",
    "n_review": "Số mẫu rà tay", "coverage": "Tỷ lệ tự nhận", "accuracy_auto": "Đúng trong phần tự nhận",
    "trust_level": "Mức tin cậy", "certainty": "Độ chắc chắn", "recall": "Recall (nhận ra được)",
    "precision": "Precision (đoán là đúng)", "support": "Số mẫu", "top_confused_with": "Hay nhầm với",
    "recommendation": "Khuyến nghị", "priority": "Ưu tiên", "severity": "Mức độ", "issue": "Vấn đề",
    "detail": "Chi tiết", "recommended_action": "Việc nên làm", "category": "Nhóm", "n_runs_selecting": "Số lần chạy chọn",
    "strongest_for_project": "Quan trọng nhất cho loại",
    "short_code": "Mã ngắn", "name_vi": "Tên tiếng Việt", "organ_vi": "Cơ quan", "name_en": "Tên tiếng Anh (GDC)",
}


def _case(column: str, mapping: dict) -> str:
    whens = " ".join(f"WHEN '{code}' THEN '{text}'" for code, text in mapping.items())
    return f"CASE {column} {whens} ELSE CAST({column} AS varchar) END"


def _yes_no(column: str) -> str:
    return f"CASE WHEN {column} THEN 'Có' ELSE 'Không' END"


SAMPLE_TYPES = {"01": "01 - u nguyên phát", "02": "02 - u tái phát", "03": "03 - ung thư máu", "05": "05 - u nguyên phát mới",
                "06": "06 - di căn", "07": "07 - di căn thêm", "11": "11 - mô lành"}
# what each sample type is made of in TCGA (checked on gold.ml_cohort); 03 is all LAML, 06 is all SKCM
SAMPLE_TYPE_MIX = {"01": "nhiều loại ung thư", "02": "rất ít mẫu", "03": "toàn LAML", "05": "ít mẫu", "06": "toàn SKCM",
                   "07": "ít mẫu", "11": "nhiều loại ung thư"}
VARIABLES = {"project_id": "Loại ung thư", "tss": "Nơi lấy mẫu", "sample_type_code": "Loại mẫu",
             "diagnosis_era": "Thời kỳ chẩn đoán"}

# codes shown in Vietnamese through calculated columns; the data keeps its codes: table -> (column, header, SQL)
CALCULATED = {
    "mart_data_health": [
        ("dataset_vi", "Loại dữ liệu", _case("dataset", {"expression": "Biểu hiện gene", "clinical": "Lâm sàng",
                                                         "annotation": "Chú giải gene"})),
        ("gate_vi", "Cổng chất lượng", _case("last_gate_status", {"gate_passed": "Đạt", "gate_failed": "Không đạt"}))],
    "mart_batch_effect": [("sample_type_vi", "Loại mẫu", _case("sample_type_code", SAMPLE_TYPES))],
    # the bar label stays short; sample count and cancer-type mix go in a second column used as the series,
    # so they show in the tooltip instead of the axis
    "mart_model_by_sample_type": [
        ("sample_type_vi", "Loại mẫu", _case("sample_type_code", SAMPLE_TYPES)),
        ("sample_type_note_vi", "Thành phần",
         _case("sample_type_code", SAMPLE_TYPE_MIX) + " || ' · n=' || CAST(n AS varchar)")],
    "mart_batch_confounding": [
        ("batch_var_vi", "Biến kỹ thuật", _case("batch_var", VARIABLES)),
        ("confounding_vi", "Mức trùng với loại ung thư",
         _case("confounding_level", {"strong": "Mạnh", "moderate": "Vừa", "weak": "Yếu", "negligible": "Không đáng kể"}))],
    "mart_model_confusion": [
        ("true_short", "Loại thật", "replace(true_project, 'TCGA-', '')"),
        ("predicted_short", "Mô hình đoán", "replace(predicted_project, 'TCGA-', '')")],
    "mart_pc_association": [("variable_vi", "Biến", _case("variable", VARIABLES))],
    "mart_model_metrics": [("split_vi", "Cách chia dữ liệu",
                            _case("split", {"patient": "Theo bệnh nhân", "leave_tss_out": "Giấu nơi lấy mẫu"}))],
    "mart_feature_stability": [("known_marker_vi", "Marker đã biết", _yes_no("is_known_marker"))],
    "mart_feature_importance": [("marker_for_project_vi", "Marker của loại này", _yes_no("is_marker_for_project"))],
    "mart_decision_threshold": [("chosen_vi", "Đang dùng", _yes_no("is_chosen"))],
}


def _uuid(kind: str, name: str) -> str:
    return str(uuid.uuid5(NS, f"{kind}:{name}"))


def metric(label: str, sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "optionName": f"metric_{_uuid('m', label)[:8]}",
            "hasCustomLabel": True}


@dataclass
class Chart:
    key: str
    name: str
    dataset: str
    viz: str
    question: str
    dims: list = field(default_factory=list)           # x / groupby / raw columns, by viz
    metrics: list = field(default_factory=list)
    where: list = field(default_factory=list)
    extra: dict = field(default_factory=dict)
    limit: int = 1000
    order_desc: bool = True

    def __post_init__(self):
        # charts show the short project code; the reference list (ct_names) keeps the full GDC id as its key
        if self.key != "ct_names":
            self.dims = [PROJECT_SHORT if d == "project_id" else f"{d}_short" if d in PROJECT_TEXT else d
                         for d in self.dims]

    @property
    def uuid(self) -> str:
        return _uuid("chart", self.key)

    def params(self) -> dict:
        filters = [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": w, "subject": None,
                    "operator": None, "comparator": None, "filterOptionName": f"f_{_uuid('f', self.key + w)[:8]}"}
                   for w in self.where]
        p = {"viz_type": self.viz, "adhoc_filters": filters, "row_limit": self.limit}
        if self.viz == "big_number_total":
            p.update(metric=self.metrics[0], y_axis_format="SMART_NUMBER", header_font_size=0.4)
        elif self.viz == "table" and not self.metrics:
            p.update(query_mode="raw", all_columns=self.dims, order_by_cols=[], server_pagination=False)
        elif self.viz == "table":
            p.update(query_mode="aggregate", groupby=self.dims, metrics=self.metrics, order_desc=self.order_desc,
                     timeseries_limit_metric=self.metrics[0], server_pagination=False)
        elif self.viz == "echarts_timeseries_bar":
            p.update(x_axis=self.dims[0], groupby=self.dims[1:], metrics=self.metrics, orientation="vertical",
                     x_axis_sort=self.metrics[0]["label"], x_axis_sort_asc=not self.order_desc, show_legend=True,
                     rich_tooltip=True, y_axis_format="SMART_NUMBER", x_axis_title_margin=30, xAxisLabelRotation=45)
        elif self.viz == "heatmap_v2":
            p.update(x_axis=self.dims[0], groupby=self.dims[1], metric=self.metrics[0], sort_x_axis="alpha_asc",
                     sort_y_axis="alpha_asc", normalize_across="heatmap", linear_color_scheme="superset_seq_1",
                     show_legend=True, show_values=False, xAxisLabelRotation=45)
        elif self.viz == "bubble_v2":
            p.update(entity=self.dims[0], series=self.dims[1], x=self.metrics[0], y=self.metrics[1],
                     size=self.metrics[2], max_bubble_size="5", opacity=0.6, show_legend=True,
                     x_axis_label="Thành phần chính 1", y_axis_label="Thành phần chính 2")
        else:
            raise ValueError(self.viz)
        p.update(self.extra)
        return p

    def query(self) -> dict:
        """The query Superset runs for this chart (stored as query_context, so /api/v1/chart/<id>/data
        works without opening the chart; bootstrap fills in the dataset id after import)."""
        if self.viz == "table" and not self.metrics:
            columns, metrics = self.dims, []
        elif self.viz == "heatmap_v2":
            columns, metrics = self.dims[:2], self.metrics[:1]
        else:
            columns, metrics = self.dims, self.metrics
        orderby = [[metrics[0], not self.order_desc]] if metrics and columns else []
        if not metrics:   # raw table: same order the chart itself uses (order_by_cols = ["column", ascending])
            orderby = [json.loads(o) for o in self.extra.get("order_by_cols", [])]
        return {"columns": columns, "metrics": metrics, "filters": [], "orderby": orderby, "row_limit": self.limit,
                "extras": {"where": " AND ".join(f"({w})" for w in self.where), "having": ""},
                "time_range": "No filter", "is_timeseries": False, "annotation_layers": [], "url_params": {},
                "custom_params": {}, "custom_form_data": {}, "applied_time_extras": {}}


latest = "is_latest"
CHARTS = [
    # ---- Data Health (BQ-01, BQ-02)
    Chart("dh_cohort", "Số mẫu dùng để huấn luyện", "mart_cohort_overview", "big_number_total", "BQ-01",
          metrics=[metric("Số mẫu", "SUM(n_ml_cohort)")]),
    Chart("dh_projects", "Số loại ung thư", "mart_cohort_overview", "big_number_total", "BQ-01",
          metrics=[metric("Số loại", "COUNT(DISTINCT project_id)")]),
    Chart("dh_gated", "Số project đạt cổng chất lượng", "mart_data_health", "big_number_total", "BQ-02",
          metrics=[metric("Số project đạt", "COUNT_IF(last_gate_status = 'gate_passed')")],
          where=["dataset = 'expression'"]),
    Chart("dh_samples", "Số mẫu theo loại ung thư", "mart_cohort_overview", "echarts_timeseries_bar", "BQ-01",
          dims=["project_id"], metrics=[metric("Có trong nguồn", "SUM(n_samples_raw)"),
                                        metric("Có dữ liệu gene", "SUM(n_with_expression)"),
                                        metric("Dùng để huấn luyện", "SUM(n_ml_cohort)")]),
    Chart("dh_excluded", "Số mẫu bị loại theo lý do", "mart_cohort_overview", "echarts_timeseries_bar", "BQ-01",
          dims=["project_id"], metrics=[metric("Không có dữ liệu gene", "SUM(n_excluded_no_expression)"),
                                        metric("Bệnh nhân đã có mẫu khác", "SUM(n_excluded_lower_priority)"),
                                        metric("Chất lượng bất thường", "SUM(n_qc_excluded)"),
                                        metric("Lý do khác", "SUM(n_excluded_other)")],
          extra={"stack": True}),
    Chart("dh_loads", "Lần nạp và kết quả kiểm tra theo project", "mart_data_health", "table", "BQ-02",
          dims=["project_id", "dataset_vi", "source_release", "last_loaded_at", "last_load_rows",
                "last_load_quarantined", "n_failed_loads", "gate_vi", "last_gate_at"],
          where=["project_id LIKE 'TCGA-%'"]),
    # ---- Cohort & Batch (BQ-03, BQ-04)
    Chart("cb_pca_project", "PCA tập mẫu, tô theo loại ung thư", "mart_batch_effect", "bubble_v2", "BQ-03",
          dims=["sample_id", "project_id"], metrics=[metric("Thành phần chính 1", "MAX(pc1)"), metric("Thành phần chính 2", "MAX(pc2)"),
                                                     metric("Số mẫu", "COUNT(*)")], where=["stage = 'raw'"], limit=20000),
    Chart("cb_pca_type", "PCA tập mẫu, tô theo loại mẫu", "mart_batch_effect", "bubble_v2", "BQ-03",
          dims=["sample_id", "sample_type_vi"], metrics=[metric("Thành phần chính 1", "MAX(pc1)"), metric("Thành phần chính 2", "MAX(pc2)"),
                                                           metric("Số mẫu", "COUNT(*)")], where=["stage = 'raw'"],
          limit=20000),
    Chart("cb_confounding", "Biến kỹ thuật trùng với loại ung thư đến đâu (Cramér's V)", "mart_batch_confounding",
          "table", "BQ-04", dims=["batch_var_vi", "cramers_v", "confounding_vi", "n_batch_levels",
                                  "pct_batch_levels_in_one_label", "n"]),
    Chart("cb_pc_r2", "Mỗi biến giải thích bao nhiêu biến thiên (PC1 đến PC3)", "mart_pc_association",
          "echarts_timeseries_bar", "BQ-03", dims=["variable_vi", "component"],
          metrics=[metric("R² vượt mức ngẫu nhiên", "MAX(r2_excess)")], where=["scope = 'all'", "component <= 3"]),
    Chart("cb_site_within", "Ảnh hưởng của nơi lấy mẫu trong từng loại ung thư (PC1)",
          "mart_pc_association", "echarts_timeseries_bar", "BQ-03", dims=["scope"],
          metrics=[metric("R² vượt mức ngẫu nhiên", "MAX(r2_excess)")],
          where=["scope <> 'all'", "variable = 'tss'", "component = 1"]),
    # ---- Models & Genes (BQ-06..BQ-11)
    Chart("mg_runs", "Các lần chạy mô hình và mức sụt khi leave-TSS-out", "mart_model_metrics", "table",
          "BQ-09/BQ-11; sắp theo độ chính xác cân bằng giảm dần, dòng xanh là mô hình dùng cho các chart bên dưới. "
          "Đã ẩn số mẫu (luôn 10343) và giờ chạy",
          dims=["run_name", "split_vi", "balanced_accuracy", "macro_f1", "roc_auc_ovr", "lift_over_baseline",
                "balanced_accuracy_multi_site", "drop_under_leave_tss_out_multi_site", "stability_jaccard"],
          where=[latest],
          extra={"order_by_cols": [json.dumps(["balanced_accuracy", False])],
                 "show_cell_bars": False,   # the green bars compete with the highlighted row
                 "column_config": {c: {"d3NumberFormat": ".3f"} for c in (
                     "balanced_accuracy", "macro_f1", "roc_auc_ovr", "lift_over_baseline",
                     "balanced_accuracy_multi_site", "drop_under_leave_tss_out_multi_site", "stability_jaccard")},
                 # columnFormatting ENTIRE_ROW paints the whole row (toAllRow alone only tinted the run_name cell)
                 "conditional_formatting": [{"column": "run_name", "operator": "=", "targetValue": REPORTED_RUN,
                                             "colorScheme": "#bfe3b4", "toAllRow": True,
                                             "columnFormatting": "ENTIRE_ROW"}]}),
    Chart("mg_split", "Độ chính xác khi giấu nơi lấy mẫu so với chia theo bệnh nhân",
          "mart_model_metrics", "echarts_timeseries_bar",
          "BQ-09/BQ-11; chỉ tính các loại ung thư có từ 2 nơi lấy mẫu (loại chỉ có một nơi, như LAML, bị bỏ vì "
          "không thể đoán khi giấu nơi đó). Độ chính xác cân bằng; chênh lệch nhỏ cho thấy mô hình dựa vào sinh học "
          "của mô hơn là nơi lấy mẫu",
          dims=[{"expressionType": "SQL", "label": "Pipeline",
                 "sqlExpression": _case("model", {"logreg": "Logistic Regression", "rf": "Random Forest"}) + " || ' + ' || "
                                  + _case("selector", {"anova": "ANOVA", "anova_l1": "ANOVA-L1", "variance": "Variance"})},
                "split_vi"],
          metrics=[metric("Độ chính xác cân bằng", "MAX(balanced_accuracy_multi_site)")],
          where=[latest, "model <> 'majority'", "seed = 42"],
          # wide chart, 4 short labels: horizontal; values on top of the bars. With a series split the x order
          # comes from x_axis_sort = how to aggregate the series ("max"), not from a metric label
          extra={"xAxisLabelRotation": 0, "show_value": True, "y_axis_format": ".3f",
                 "x_axis_sort": "max", "x_axis_sort_asc": False}),
    Chart("mg_confusion", "Thống kê số mẫu phân loại nhầm (Cột - giá trị mô hình dự đoán, Hàng - giá trị thật của mẫu)", "mart_model_confusion", "heatmap_v2",
          "Mô hình " + REPORTED.strip("()") + ". Hàng là loại ung thư thật, cột là loại mô hình đoán; chỉ gồm các ô nhầm "
          "(không có đường chéo là các ca đoán đúng). Rê chuột vào ô để đọc số mẫu",
          dims=["predicted_short", "true_short"], metrics=[metric("Số mẫu", "SUM(n)")],
          where=[latest, f"run_name = '{REPORTED_RUN}'"], limit=2000,
          # every label on both axes (-1 lets ECharts drop half), ACC at the top; labels are short codes (no "TCGA-")
          extra={"xscale_interval": 1, "yscale_interval": 1, "sort_y_axis": "alpha_desc",
                 "left_margin": 50, "bottom_margin": 50}),
    Chart("mg_f1", f"Điểm F1 theo loại ung thư {REPORTED}", "mart_model_class_metrics", "echarts_timeseries_bar", "BQ-09",
          dims=["project_id"], metrics=[metric("Điểm F1", "MAX(f1)")], where=[latest, f"run_name = '{REPORTED_RUN}'"],
          order_desc=False),
    # Removed from the dashboard (2026-12-17): sample type is confounded with cancer type (03 = all LAML,
    # 06 = all SKCM) and only SKCM has two usable types. Restore by uncommenting and re-adding it to DASHBOARDS.
    # Chart("mg_sample_type", f"Độ đúng theo loại mẫu {REPORTED}: cẩn thận, lẫn với loại ung thư",
    #       "mart_model_by_sample_type", "echarts_timeseries_bar",
    #       "Mẫu 03 toàn LAML và mẫu 06 toàn SKCM, nên các cột đo loại ung thư chứ không đo loại mẫu; "
    #       "cột có ít mẫu thì kém tin cậy", dims=["sample_type_vi", "sample_type_note_vi"],
    #       metrics=[metric("Tỷ lệ đúng", "MAX(accuracy)")], where=[latest, f"run_name = '{REPORTED_RUN}'"],
    #       extra={"stack": True, "show_legend": False}),
    Chart("mg_markers", f"Marker đã biết trong 25 gene đứng đầu mỗi loại {REPORTED}", "mart_marker_recovery", "table",
          "BQ-08", dims=["project_id", "n_markers", "n_found", "markers_found", "best_rank"],
          where=[latest, f"run_name = '{REPORTED_RUN}'"]),
    Chart("mg_stable", "Gene được chọn ở mọi fold", "mart_feature_stability", "table", "BQ-07",
          dims=["hgnc_symbol", "known_marker_vi"], metrics=[metric("Số lần chạy chọn gene này ở mọi fold",
                                                                   "COUNT(DISTINCT run_id)")],
          where=[latest, "split = 'patient'", "selection_frequency = 1"], limit=60),
    Chart("mg_top_genes", f"5 gene quan trọng nhất mỗi loại {REPORTED}", "mart_feature_importance",
          "table", "BQ-06/BQ-08", dims=["project_id", "rank", "hgnc_symbol", "importance", "marker_for_project_vi"],
          where=[latest, f"run_name = '{REPORTED_RUN}'", "rank <= 5"]),
    # ---- Glossary
    Chart("ct_names", "Bảng mã loại ung thư TCGA", "mart_cancer_type", "table", "reference",
          dims=["project_id", "short_code", "name_vi", "organ_vi", "name_en"],
          extra={"order_by_cols": [json.dumps(["project_id", True])], "include_search": True}),
    # ---- Decision support
    Chart("ds_threshold", f"Ngưỡng tin cậy: tự nhận bao nhiêu, đúng bao nhiêu {REPORTED}", "mart_decision_threshold",
          "echarts_timeseries_bar", "decision", dims=["threshold_label"],
          metrics=[metric("Tỷ lệ tự nhận", "MAX(coverage)"), metric("Đúng trong phần tự nhận", "MAX(accuracy_auto)"),
                   metric("Đúng trong phần rà tay", "MAX(accuracy_review)")],
          where=[latest, f"run_name = '{REPORTED_RUN}'"],
          extra={"x_axis_sort": "threshold_label", "x_axis_sort_asc": True, "y_axis_format": ".0%"}),
    Chart("ds_threshold_table", f"Khối lượng rà tay ở từng ngưỡng {REPORTED}", "mart_decision_threshold", "table", "decision",
          dims=["threshold_label", "chosen_vi", "n_auto", "errors_auto", "n_review", "coverage", "accuracy_auto"],
          where=[latest, f"run_name = '{REPORTED_RUN}'"], extra={"order_by_cols": [json.dumps(["threshold_label", True])]}),
    Chart("ds_trust_count", f"Số loại ung thư theo mức tin cậy {REPORTED}", "mart_decision_class_trust",
          "echarts_timeseries_bar", "decision", dims=["trust_level", "certainty"],
          metrics=[metric("Số loại", "COUNT(*)")], where=[latest, f"run_name = '{REPORTED_RUN}'"],
          extra={"stack": True}),
    Chart("ds_trust", f"Nên làm gì với từng loại ung thư {REPORTED}", "mart_decision_class_trust", "table", "decision",
          dims=["project_id", "trust_level", "certainty", "recall", "precision", "support", "top_confused_with",
                "recommendation"],
          where=[latest, f"run_name = '{REPORTED_RUN}'"], extra={"order_by_cols": [json.dumps(["recall", True])]}),
    Chart("ds_actions", "Dữ liệu cần xử lý hoặc theo dõi", "mart_decision_data_actions", "table", "decision",
          dims=["priority", "severity", "project_id", "issue", "detail", "recommended_action"],
          extra={"order_by_cols": [json.dumps(["priority", True])]}),
    Chart("ds_genes", "Gene ổn định: bước tiếp theo", "mart_decision_gene_shortlist", "table", "decision",
          dims=["hgnc_symbol", "category", "n_runs_selecting", "strongest_for_project", "recommended_action"],
          extra={"order_by_cols": [json.dumps(["category", True])]}),
]

DASHBOARDS = {
    "data-health": ("Sức khỏe dữ liệu", [
        ("md", '**Sức khỏe dữ liệu (BQ-01, BQ-02).** Từ file nguồn TCGA đến tập mẫu huấn luyện: mỗi loại ung thư có bao nhiêu mẫu ở từng bước, vì sao mẫu bị loại (mỗi lần loại đều có lý do được ghi), và lần nạp hiện hành của từng project có qua cổng chất lượng không. Nguồn: GDC Data Release 40 (biểu hiện gene) và 41 (lâm sàng), lấy qua UCSC Xena. Mô lành được giữ riêng nên không nằm trong các lý do loại.', 12, 14),
        [("dh_cohort", 4, 30), ("dh_projects", 4, 30), ("dh_gated", 4, 30)],
        [("dh_samples", 12, 60)],
        [("dh_excluded", 12, 55)],
        [("dh_loads", 12, 70)],
    ]),
    "cohort-batch": ("Tập mẫu và nhiễu kỹ thuật", [
        ("md", "**Tập mẫu và nhiễu kỹ thuật (BQ-03, BQ-04).** Mẫu tụm lại theo loại ung thư (hai thành phần chính đầu). Mỗi nơi lấy mẫu chỉ gửi một loại ung thư (Cramér's V 0,97; 712/712 nơi), nên về nguyên tắc mô hình có thể học nơi lấy mẫu thay vì học mô: trang Mô hình và gene kiểm tra điều đó bằng leave-TSS-out. Trong cùng một loại, nơi lấy mẫu giải thích ít, đáng chú ý nhất là READ.", 12, 16),
        [("cb_pca_project", 6, 70), ("cb_pca_type", 6, 70)],
        [("cb_confounding", 12, 35)],
        [("cb_pc_r2", 6, 55), ("cb_site_within", 6, 55)],
    ]),
    "models-genes": ("Mô hình và gene", [
        ("md", '**Mô hình và gene (BQ-06 đến BQ-11).** Phân loại 33 loại ung thư, so với cách đoán loại đông nhất (độ chính xác cân bằng 0,03). *Chia theo bệnh nhân:* không bệnh nhân nào nằm ở cả hai phía. *Leave-TSS-out:* giấu hẳn một số nơi lấy mẫu; mức sụt nhỏ (khoảng 0,02, không tính LAML chỉ có một nơi) cho thấy mô hình dựa vào sinh học của mô. Các cặp hay nhầm là những loại gần nhau về sinh học.', 12, 16),
        [("mg_runs", 12, 45)],
        [("mg_split", 12, 55)],
        [("mg_confusion", 7, 80), ("mg_f1", 5, 80)],
        [("mg_markers", 6, 60), ("mg_stable", 6, 60)],
        [("mg_top_genes", 12, 60)],
    ]),
    "cancer-types": ("Danh mục loại ung thư", [
        ("md", "**Danh mục loại ung thư.** Tra mã dùng trên các trang khác (ví dụ READ = ung thư trực tràng). Tên tiếng "
               "Anh là tên project của GDC; tên tiếng Việt do nhóm dự án dịch, chưa được chuyên gia y khoa rà.", 12, 12),
        [("ct_names", 12, 100)],
    ]),
    "decision-support": ("Hỗ trợ quyết định", [
        ("md", '**Hỗ trợ quyết định.** Tự nhận kết quả khi xác suất >= 0.90, thấp hơn thì chuyển người rà. Theo loại ung thư: **Dùng được** = precision và recall >= 0.90; **Cần rà soát** = cả hai >= 0.75; còn lại là **Không dựa vào**; *Sát ngưỡng* = chưa đủ mẫu để chắc mức đó. Đây là ngưỡng do con người chọn, cần xem lại khi dữ liệu thay đổi. Giới hạn: đo bằng cross-validation trên TCGA, xác suất của mô hình chưa được hiệu chuẩn, và đây là phân tích dữ liệu, không phải chẩn đoán. LAML chỉ có một nơi lấy mẫu nên mức tin cậy của loại này chưa kiểm chứng được.', 12, 20),
        [("ds_threshold", 7, 55), ("ds_threshold_table", 5, 55)],
        [("ds_trust_count", 4, 70), ("ds_trust", 8, 70)],
        [("ds_actions", 12, 50)],
        [("ds_genes", 12, 60)],
    ]),
}


def _columns(table: str) -> list[dict]:
    from tests.helpers import trino_query

    rows = trino_query(f"SELECT column_name, data_type FROM iceberg.information_schema.columns "
                       f"WHERE table_schema = 'gold' AND table_name = '{table}' ORDER BY ordinal_position")
    columns = [{"column_name": name, "verbose_name": LABELS.get(name), "is_dttm": data_type.startswith("timestamp"),
             "is_active": True, "type": data_type.upper(), "advanced_data_type": None,
             "groupby": data_type not in ("double", "real"), "filterable": True, "expression": None,
             "description": None, "python_date_format": None, "extra": None} for name, data_type in rows]
    calculated = list(CALCULATED.get(table, []))
    if any(name == "project_id" for name, _ in rows):   # short code ("READ") for display; the data keeps TCGA-READ
        calculated.append((PROJECT_SHORT, LABELS["project_id"], "replace(project_id, 'TCGA-', '')"))
    for name, _ in rows:
        if name in PROJECT_TEXT:
            calculated.append((f"{name}_short", LABELS.get(name), f"replace({name}, 'TCGA-', '')"))
    for name, header, sql in calculated:
        columns.append({"column_name": name, "verbose_name": header, "is_dttm": False, "is_active": True,
                        "type": "VARCHAR", "advanced_data_type": None, "groupby": True, "filterable": True,
                        "expression": sql, "description": None, "python_date_format": None, "extra": None})
    return columns


def _position(title: str, layout: list) -> dict:
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}}}
    names = {c.key: c for c in CHARTS}
    for i, row in enumerate(layout):
        row_id = f"ROW-{i}"
        items = [row] if isinstance(row, tuple) else row
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for j, item in enumerate(items):
            if item[0] == "md":
                _, text, width, height = item
                item_id = f"MARKDOWN-{i}-{j}"
                pos[item_id] = {"type": "MARKDOWN", "id": item_id, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                                "meta": {"code": text, "width": width, "height": height}}
            else:
                key, width, height = item
                chart = names[key]
                item_id = f"CHART-{key}"
                pos[item_id] = {"type": "CHART", "id": item_id, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                                "meta": {"width": width, "height": height, "chartId": 0, "uuid": chart.uuid,
                                         "sliceName": chart.name}}
            pos[row_id]["children"].append(item_id)
    return pos


def _cancer_type_filter(slug: str) -> dict:
    """Dashboard filter "Cancer type": applies to every chart whose dataset has a project_id column."""
    return {"id": f"NATIVE_FILTER-{_uuid('filter', slug)[:8]}", "type": "NATIVE_FILTER", "name": "Loại ung thư",
            "filterType": "filter_select", "description": "Mã project TCGA; chart tổng hợp không đổi theo bộ lọc",
            "targets": [{"datasetUuid": _uuid("dataset", CANCER_TYPE_FILTER[slug]), "column": {"name": "project_id"}}],
            "controlValues": {"multiSelect": True, "enableEmptyFilter": False, "defaultToFirstItem": False,
                              "inverseSelection": False, "searchAllOptions": False},
            "defaultDataMask": {"extraFormData": {}, "filterState": {}}, "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []}}


def build(out: Path = OUT) -> dict:
    if out.exists():
        shutil.rmtree(out)
    db_uuid = _uuid("database", DATABASE)
    files = {
        "metadata.yaml": {"version": "1.0.0", "type": "Dashboard", "timestamp": "2026-11-30T00:00:00+00:00"},
        "databases/Lakehouse_Trino_Gold.yaml": {
            "database_name": DATABASE, "sqlalchemy_uri": "trino://superset:XXXXXXXXXX@trino:8443/iceberg",
            "cache_timeout": None, "expose_in_sqllab": True, "allow_run_async": False, "allow_ctas": False,
            "impersonate_user": True,       # Trino runs each chart as the logged-in user (see superset_config.py)
            "allow_cvas": False, "allow_dml": False, "allow_file_upload": False,
            "extra": {"engine_params": {"connect_args": {"http_scheme": "https", "verify": "/app/certs/trino-ca.crt"}},
                      "metadata_params": {}, "schemas_allowed_for_file_upload": []},
            "uuid": db_uuid, "version": "1.0.0"},
    }
    for table, details in DATASETS.items():
        files[f"datasets/Lakehouse_Trino_Gold/{table}.yaml"] = {
            "table_name": table, "main_dttm_col": None, "description": details, "default_endpoint": None,
            "offset": 0, "cache_timeout": None, "schema": "gold", "catalog": None, "sql": None, "params": None,
            "template_params": None, "filter_select_enabled": True, "fetch_values_predicate": None,
            "extra": json.dumps({"certification": {"certified_by": CERTIFIED_BY, "details": details}}),
            "normalize_columns": False, "always_filter_main_dttm": False, "uuid": _uuid("dataset", table),
            "metrics": [{"metric_name": "count", "verbose_name": "Số dòng", "metric_type": "count",
                         "expression": "COUNT(*)", "description": None, "d3format": None, "currency": None,
                         "extra": None, "warning_text": None}],
            "columns": _columns(table), "version": "1.0.0", "database_uuid": db_uuid}
    for chart in CHARTS:
        files[f"charts/{chart.key}.yaml"] = {
            "slice_name": chart.name, "description": f"{chart.question}. Nguồn: gold.{chart.dataset}.",
            "certified_by": None, "certification_details": None, "viz_type": chart.viz, "params": chart.params(),
            "query_context": json.dumps({"datasource": {"id": 0, "type": "table"}, "force": False,
                                         "queries": [chart.query()], "form_data": chart.params(),
                                         "result_format": "json", "result_type": "full"}),
            "cache_timeout": None, "uuid": chart.uuid, "version": "1.0.0",
            "dataset_uuid": _uuid("dataset", chart.dataset)}
    for slug, (title, layout) in DASHBOARDS.items():
        files[f"dashboards/{slug}.yaml"] = {
            "dashboard_title": title, "description": None, "css": "", "slug": slug, "certified_by": CERTIFIED_BY,
            "certification_details": "Dựng từ các mart Gold của dbt đã kiểm thử", "published": True,
            "uuid": _uuid("dashboard", slug), "position": _position(title, layout),
            "metadata": {"color_scheme": "supersetColors", "refresh_frequency": 0, "expanded_slices": {},
                         "label_colors": {}, "timed_refresh_immune_slices": [], "cross_filters_enabled": True,
                         "native_filter_configuration": [_cancer_type_filter(slug)], "shared_label_colors": [], "color_scheme_domain": []},
            "version": "1.0.0"}
    for path, content in files.items():
        target = out / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(yaml.safe_dump(content, sort_keys=False, allow_unicode=True, width=120))
    return {"datasets": len(DATASETS), "charts": len(CHARTS), "dashboards": len(DASHBOARDS)}


if __name__ == "__main__":
    print(build())
