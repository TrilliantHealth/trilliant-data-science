"""URI reporting for objects encountered by the argument pickler."""

from dataclasses import dataclass, field

from thds.core import source

from . import run_summary


@dataclass
class ArgumentUris:
    visited: list[object] = field(default_factory=list)
    replaced: dict[int, object] = field(default_factory=dict)

    def collect(self) -> set[str]:
        """Inspect after serialization: a material() accessor may itself submit work."""
        uris: set[str] = set()
        try:
            for value in self.visited:
                run_summary.collect_source_uri(uris, value)
            for value in self.replaced.values():
                if isinstance(value, source.Source):
                    run_summary.collect_source_uri(uris, value)
                else:
                    # The argument pickler saw a persistent ID in place of this object's contents.
                    uris.update(run_summary.extract_source_uris(value))
        finally:
            self.visited.clear()
            self.replaced.clear()
        return uris
