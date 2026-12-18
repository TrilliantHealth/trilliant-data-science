"""This helps me guard against typos..."""

from thds.mops.k8s.namespace import parse_namespace


def test_namespace():
    assert "yu-zhang" == parse_namespace("Yu_Zhang")
