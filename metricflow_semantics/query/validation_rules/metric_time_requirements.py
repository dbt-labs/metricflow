from __future__ import annotations

import typing
from typing import List, Sequence, Set, Tuple

from metricflow_semantics.model.linkable_element_property import GroupByItemProperty
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.model.semantics.element_filter import GroupByItemSetFilter
from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import (
    MetricFlowQueryResolutionIssue,
    MetricFlowQueryResolutionIssueSet,
)
from metricflow_semantics.query.issues.parsing.cumulative_metric_requires_metric_time import (
    CumulativeMetricRequiresMetricTimeIssue,
)
from metricflow_semantics.query.issues.parsing.offset_metric_requires_metric_time import (
    OffsetMetricRequiresMetricTimeIssue,
)
from metricflow_semantics.query.resolver_inputs.query_resolver_inputs import ResolverInputForQuery
from metricflow_semantics.query.validation_rules.base_validation_rule import PostResolutionQueryValidationRule
from metricflow_semantics.specs.instance_spec import LinkableInstanceSpec
from metricflow_semantics.toolkit.collections.ordered_set import OrderedSet
from typing_extensions import override

from metricflow_semantic_interfaces.enum_extension import assert_values_exhausted
from metricflow_semantic_interfaces.naming.keywords import METRIC_TIME_ELEMENT_NAME
from metricflow_semantic_interfaces.protocols import Metric, WhereFilterIntersection
from metricflow_semantic_interfaces.references import EntityReference, MetricReference
from metricflow_semantic_interfaces.type_enums import MetricType

if typing.TYPE_CHECKING:
    from metricflow_semantics.query.query_resolver import ResolveGroupByItemsResult, ResolveMetricsResult


class MetricTimeQueryValidationRule(PostResolutionQueryValidationRule):
    """Validates cases where a query requires metric_time to be specified as a group-by-item.

    Currently, known cases are:

    * Cumulative metrics.
    * Derived metrics with an offset time.
    """

    def __init__(  # noqa: D107
        self,
        manifest_lookup: SemanticManifestLookup,
        resolver_input_for_query: ResolverInputForQuery,
        resolve_group_by_item_result: ResolveGroupByItemsResult,
        resolve_metric_result: ResolveMetricsResult,
    ) -> None:
        super().__init__(
            manifest_lookup=manifest_lookup,
            resolver_input_for_query=resolver_input_for_query,
            resolve_group_by_item_result=resolve_group_by_item_result,
            resolve_metric_result=resolve_metric_result,
        )

        self._query_includes_metric_time = not self._resolve_group_by_item_result.linkable_element_set.filter(
            GroupByItemSetFilter.create(any_properties_allowlist=(GroupByItemProperty.METRIC_TIME,))
        ).is_empty

    def _query_includes_agg_time_dimension_of_metric(self, metric_reference: MetricReference) -> bool:
        valid_agg_time_dimensions: OrderedSet[
            LinkableInstanceSpec
        ] = self._manifest_lookup.metric_lookup.get_aggregation_time_dimension_specs(metric_reference)
        return len(valid_agg_time_dimensions.intersection(self._resolve_group_by_item_result.group_by_item_specs)) > 0

    def _filter_references_metric_accumulation_time(
        self,
        metric_reference: MetricReference,
        metric: Metric,
    ) -> bool:
        """Return whether a query-level or metric-level filter references this metric's accumulation time.

        Match both the entity path and element name so a same-named time dimension on an unrelated entity does not
        trigger validation. Both Dimension(...) and TimeDimension(...) calls are included because either can appear
        in a filter template.
        """
        accumulation_time_references: Set[Tuple[Tuple[EntityReference, ...], str]] = {
            ((), METRIC_TIME_ELEMENT_NAME)
        }
        accumulation_time_references.update(
            (spec.entity_links, spec.element_name)
            for spec in self._manifest_lookup.metric_lookup.get_aggregation_time_dimension_specs(metric_reference)
        )

        filter_intersections = [self._resolver_input_for_query.filter_input.where_filter_intersection]
        if metric.filter is not None:
            filter_intersections.append(metric.filter)

        custom_granularity_names = tuple(self._manifest_lookup.custom_granularities.keys())
        for filter_intersection in filter_intersections:
            for _, parameter_sets in filter_intersection.filter_expression_parameter_sets(
                custom_granularity_names=custom_granularity_names
            ):
                for call_parameter_set in parameter_sets.time_dimension_call_parameter_sets:
                    if (
                        call_parameter_set.entity_path,
                        call_parameter_set.time_dimension_reference.element_name,
                    ) in accumulation_time_references:
                        return True

                for call_parameter_set in parameter_sets.dimension_call_parameter_sets:
                    if (
                        call_parameter_set.entity_path,
                        call_parameter_set.dimension_reference.element_name,
                    ) in accumulation_time_references:
                        return True

        return False

    def _validate_cumulative_metric(
        self,
        metric_reference: MetricReference,
        metric: Metric,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> Sequence[MetricFlowQueryResolutionIssue]:
        cumulative_type_params = metric.type_params.cumulative_type_params if metric.type_params is not None else None
        has_window_or_grain_to_date = cumulative_type_params is not None and (
            cumulative_type_params.window is not None or cumulative_type_params.grain_to_date is not None
        )

        # All-time cumulative metrics normally do not need a time dimension in the group-by. A filter on their
        # accumulation time changes that: without the time dimension, the running totals can be summed across time.
        filter_references_accumulation_time = self._filter_references_metric_accumulation_time(
            metric_reference=metric_reference,
            metric=metric,
        )

        if not has_window_or_grain_to_date and not filter_references_accumulation_time:
            return ()

        if self._query_includes_metric_time or self._query_includes_agg_time_dimension_of_metric(metric_reference):
            return ()

        return (
            CumulativeMetricRequiresMetricTimeIssue.from_parameters(
                metric_reference=metric_reference,
                query_resolution_path=resolution_path,
            ),
        )

    def _validate_derived_metric(
        self,
        metric_reference: MetricReference,
        metric: Metric,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> Sequence[MetricFlowQueryResolutionIssue]:
        has_time_offset = any(
            input_metric.offset_window is not None or input_metric.offset_to_grain is not None
            for input_metric in metric.input_metrics
        )

        # If a derived metric does not define a time offset, then there are no requirements on what's in the group-by
        # items.
        if not has_time_offset:
            return ()

        # If a derived metric has a time offset, then the query needs to include `metric_time` or the aggregation time
        # dimension of a metric.
        if self._query_includes_metric_time or self._query_includes_agg_time_dimension_of_metric(metric_reference):
            return ()

        return (
            OffsetMetricRequiresMetricTimeIssue.from_parameters(
                metric_reference=metric_reference,
                input_metrics=metric.input_metrics,
                query_resolution_path=resolution_path,
            ),
        )

    @override
    def validate_complex_metric_in_resolution_dag(
        self,
        metric_reference: MetricReference,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        metric = self._manifest_lookup.metric_lookup.get_metric(metric_reference)
        issues: List[MetricFlowQueryResolutionIssue] = []

        if metric.type is MetricType.CUMULATIVE:
            issues.extend(
                self._validate_cumulative_metric(
                    metric_reference=metric_reference,
                    metric=metric,
                    resolution_path=resolution_path,
                )
            )

        elif metric.type is MetricType.RATIO or metric.type is MetricType.DERIVED:
            issues.extend(
                self._validate_derived_metric(
                    metric_reference=metric_reference,
                    metric=metric,
                    resolution_path=resolution_path,
                )
            )
        elif metric.type is MetricType.SIMPLE:
            pass
        elif metric.type is MetricType.CONVERSION:
            pass
        else:
            assert_values_exhausted(metric.type)

        return MetricFlowQueryResolutionIssueSet(issues=tuple(issues))

    @override
    def validate_query_in_resolution_dag(
        self,
        metrics_in_query: Sequence[MetricReference],
        where_filter_intersection: WhereFilterIntersection,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        # Cumulative metric filter validation runs at each cumulative metric node in the resolution DAG. This covers
        # cumulative metrics nested under derived metrics as well as filters defined directly on a metric.
        return MetricFlowQueryResolutionIssueSet.empty_instance()

    @override
    def validate_simple_metric_in_resolution_dag(
        self,
        metric_reference: MetricReference,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        return MetricFlowQueryResolutionIssueSet.empty_instance()
