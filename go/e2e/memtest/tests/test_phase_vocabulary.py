"""Phase vocabulary: configurable windows must flow through the whole chain.

The sampler historically accepted four literal phase names. With configurable
windows the collection scripts emit startup_<N>s and steady_<N>s, so the
sampler must accept the pattern and the analysis must key on the phase family
(startup / steady / load / post_load) instead of the literal name.
"""

import os
import sys

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tools")
)

import mem_aggregate  # noqa: E402
import mem_report_figures  # noqa: E402
import mem_report_table  # noqa: E402
import mem_sampler  # noqa: E402


class TestSamplerPhaseVocabulary:
    def test_configurable_startup_phase_accepted(self):
        assert mem_sampler.valid_phase("startup_600s")

    def test_configurable_steady_phase_accepted(self):
        assert mem_sampler.valid_phase("steady_60s")

    def test_legacy_literals_accepted(self):
        for phase in ("startup_30s", "steady_5min", "load", "post_load"):
            assert mem_sampler.valid_phase(phase)

    def test_garbage_rejected(self):
        import pytest

        for bad in ("startup", "steady_", "load_30s", "post_load_30s", "boot"):
            with pytest.raises(mem_sampler.argparse.ArgumentTypeError):
                mem_sampler.valid_phase(bad)


class TestPhaseFamily:
    def test_family_of_each_shape(self):
        assert mem_aggregate.phase_family("startup_30s") == "startup"
        assert mem_aggregate.phase_family("startup_600s") == "startup"
        assert mem_aggregate.phase_family("steady_5min") == "steady"
        assert mem_aggregate.phase_family("steady_60s") == "steady"
        assert mem_aggregate.phase_family("load") == "load"
        assert mem_aggregate.phase_family("post_load") == "post_load"

    def test_control_name_unqualified_only_for_steady(self):
        assert mem_aggregate.control_name("steady_60s") == "raylet_control"
        assert mem_aggregate.control_name("steady_5min") == "raylet_control"
        assert mem_aggregate.control_name("load") == "raylet_control:load"

    def test_component_delta_name_unqualified_only_for_steady(self):
        assert mem_aggregate.delta_name("log_monitor", "steady_60s") == (
            "component_delta:log_monitor"
        )
        assert mem_aggregate.delta_name("log_monitor", "startup_30s") == (
            "component_delta:log_monitor:startup_30s"
        )


class TestTablePhaseOrder:
    def test_order_by_family(self):
        assert mem_report_table.order_phases(
            ["load", "steady_60s", "post_load", "startup_600s"]
        ) == ["startup_600s", "steady_60s", "load", "post_load"]

    def test_legacy_order_unchanged(self):
        assert mem_report_table.order_phases(
            ["load", "steady_5min", "post_load", "startup_30s"]
        ) == ["startup_30s", "steady_5min", "load", "post_load"]


class TestFigurePhaseOrder:
    def test_figure_phases_derived_and_ordered(self):
        assert mem_report_figures.ordered_phases(
            ["steady_60s", "startup_600s", "load", "post_load"]
        ) == ["startup_600s", "steady_60s", "load", "post_load"]
