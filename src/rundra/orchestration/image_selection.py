"""Candidate order shared by prebuilt planning, inspection and acquisition."""

from __future__ import annotations

from pathlib import PurePath

from rundra.domain.preparation import PreparationImage, PreparationPlan


def prebuilt_candidates[P: PurePath](
    image: PreparationImage,
    *,
    cache_root: P | None,
    project_root: P | None,
    search_paths: tuple[P, ...],
) -> tuple[P, ...]:
    paths: list[P] = []
    if image.sha256 is not None and cache_root is not None:
        paths.append(cache_root / "images" / f"{image.sha256}.sif")
    if project_root is not None:
        paths.append(project_root / image.name)
    paths.extend(directory / image.name for directory in search_paths)
    return tuple(dict.fromkeys(paths))


def image_prediction(plan: PreparationPlan) -> dict[str, object]:
    location = plan.selected_location or plan.requested_location
    base: dict[str, object] = {
        "status": "unverified",
        "location": location,
        "compute_node_verified": False,
    }
    image = plan.recipe.image
    if not isinstance(image, PreparationImage):
        return {
            **base,
            "policy": "definition",
            "candidate_templates": [],
            "registry_fallback": False,
        }
    candidates = prebuilt_candidates(
        image,
        cache_root=PurePath("{cache_root}"),
        project_root=PurePath("{project_root}") if location == "local" else None,
        search_paths=(PurePath("{image_search_path}"),),
    )
    return {
        **base,
        "policy": "verify_pin" if image.sha256 else "trust_existing",
        "candidate_templates": [str(path) for path in candidates],
        "expected_sha256": image.sha256,
        "registry_fallback": image.sha256 is not None and not plan.offline,
    }
