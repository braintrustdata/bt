#!/usr/bin/env python3
import argparse
import asyncio
import inspect
import json
import os
import sys
from contextlib import nullcontext, redirect_stdout
from typing import Any

from python_runner_common import (
    collect_python_sources,
    import_file,
    normalize_file_list,
    purge_local_modules,
    python_version,
    resolve_module_info,
    strip_extended_length_prefix,
)


def to_json_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, list):
        return [to_json_value(item) for item in value]
    if isinstance(value, tuple):
        return [to_json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): to_json_value(val) for key, val in value.items()}
    if hasattr(value, "model_dump"):
        return to_json_value(value.model_dump())
    if hasattr(value, "dict"):
        return to_json_value(value.dict())
    if hasattr(value, "__dict__"):
        result: dict[str, Any] = {}
        for key, val in vars(value).items():
            if key.startswith("_"):
                continue
            result[key] = to_json_value(val)
        return result
    return str(value)


def load_framework_globals() -> tuple[Any, Any, Any, Any]:
    # Prefer current SDK layout first:
    # - braintrust.framework2 exposes module-level `global_`
    # - braintrust.framework exposes `_set_lazy_load`
    try:
        from braintrust.framework import _set_lazy_load as lazy
        from braintrust.framework2 import global_ as global_state

        parameters = getattr(global_state, "parameters", [])
        return global_state.functions, global_state.prompts, parameters, lazy
    except (ImportError, ModuleNotFoundError):
        # Backward compatibility with older SDK layout.
        from braintrust.framework2.global_ import functions, prompts
        from braintrust.framework2.lazy_load import _set_lazy_load as lazy

        try:
            from braintrust.framework2.global_ import parameters
        except ImportError:
            parameters = []

        return functions, prompts, parameters, lazy


def normalize_project_selector(project: Any) -> tuple[str | None, str | None]:
    if project is None:
        return None, None

    if isinstance(project, str):
        trimmed = project.strip()
        if trimmed:
            return None, trimmed
        return None, None

    if isinstance(project, dict):
        project_id = project.get("project_id")
        project_name = project.get("project_name")
        if isinstance(project_id, str) and project_id.strip():
            return project_id.strip(), None
        if isinstance(project_name, str) and project_name.strip():
            return None, project_name.strip()
        return None, None

    project_id = getattr(project, "project_id", None)
    project_name = getattr(project, "project_name", None)
    if isinstance(project_id, str) and project_id.strip():
        return project_id.strip(), None
    if isinstance(project_name, str) and project_name.strip():
        return None, project_name.strip()
    # braintrust.framework2.Project exposes `.name`.
    project_display_name = getattr(project, "name", None)
    if isinstance(project_display_name, str) and project_display_name.strip():
        return None, project_display_name.strip()
    return None, None


def project_selector_fields(project: Any) -> dict[str, str]:
    project_id, project_name = normalize_project_selector(project)
    if project_id:
        return {"project_id": project_id}
    if not project_name:
        return {}
    fields = {"project_name": project_name}
    # braintrust.framework2.Project exposes `.project_group_name` on SDKs that support project groups.
    project_group_name = getattr(project, "project_group_name", None)
    if isinstance(project_group_name, str) and project_group_name.strip():
        fields["project_group_name"] = project_group_name.strip()
    return fields


def normalize_function_type(raw: Any) -> str | None:
    if isinstance(raw, str):
        value = raw.strip()
        return value if value else None

    value_attr = getattr(raw, "value", None)
    if isinstance(value_attr, str):
        value = value_attr.strip()
        return value if value else None

    name_attr = getattr(raw, "name", None)
    if isinstance(name_attr, str):
        value = name_attr.strip().lower()
        return value if value else None

    return None


def pydantic_to_json_schema(model: Any) -> Any | None:
    if model is None:
        return None
    if hasattr(model, "model_json_schema"):
        return to_json_value(model.model_json_schema())
    if hasattr(model, "schema"):
        return to_json_value(model.schema())
    return None


def selector_to_project_placeholder(project: Any) -> str:
    project_id, project_name = normalize_project_selector(project)
    if project_id:
        return project_id
    if project_name:
        return f"name:{project_name}"
    return ""


def import_module_name_from_cwd(cwd: str, source_file: str) -> str | None:
    try:
        rel = os.path.relpath(source_file, cwd)
    except ValueError:
        return None

    parent_prefix = os.pardir + os.sep
    if rel == os.pardir or rel.startswith(parent_prefix):
        return None

    module = os.path.splitext(rel)[0]
    module = module.replace("-", "_")
    module = module.replace(os.sep, ".")
    if os.altsep:
        module = module.replace(os.altsep, ".")
    return module


def imported_from_root(root: str, source_file: str) -> bool:
    module_name = import_module_name_from_cwd(root, source_file)
    if module_name is None:
        return False
    module = sys.modules.get(module_name.removesuffix(".__init__"))
    module_file = getattr(module, "__file__", None)
    return module_file is not None and os.path.abspath(module_file) == source_file


def package_init_sources_for_module(cwd: str, module_name: str) -> list[str]:
    package_parts = [part for part in module_name.split(".")[:-1] if part]
    if not package_parts:
        return []
    sources: list[str] = []
    current = cwd
    for part in package_parts:
        current = os.path.join(current, part)
        init_path = os.path.join(current, "__init__.py")
        if os.path.isfile(init_path):
            sources.append(os.path.abspath(init_path))
    return sources


class Resolver:
    def get(self, project: Any) -> str:
        return selector_to_project_placeholder(project)

    async def resolve(self, project: Any) -> str:
        return self.get(project)


def clear_registry(registry: Any) -> None:
    if hasattr(registry, "clear"):
        registry.clear()


def collect_code_entries(functions_registry: Any) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    items = functions_registry if isinstance(functions_registry, list) else list(functions_registry)
    for index, item in enumerate(items):
        name = getattr(item, "name", None)
        slug = getattr(item, "slug", None)
        if not isinstance(name, str) or not isinstance(slug, str) or not name or not slug:
            continue

        entry: dict[str, Any] = {
            "kind": "code",
            "name": name,
            "slug": slug,
            "location": {"type": "function", "index": index},
        }
        description = getattr(item, "description", None)
        if isinstance(description, str):
            entry["description"] = description
        function_type = (
            getattr(item, "type", None)
            or getattr(item, "function_type", None)
            or getattr(item, "type_", None)
        )
        normalized_function_type = normalize_function_type(function_type)
        if normalized_function_type:
            entry["function_type"] = normalized_function_type
        parameters_model = getattr(item, "parameters", None)
        if parameters_model is None:
            raise ValueError(f"Function {name} has no supplied parameters")
        parameters_schema = pydantic_to_json_schema(parameters_model)
        if parameters_schema is None:
            raise ValueError(f"Function {name} has invalid parameters schema")
        function_schema: dict[str, Any] = {"parameters": parameters_schema}
        returns_model = getattr(item, "returns", None)
        if returns_model is not None:
            returns_schema = pydantic_to_json_schema(returns_model)
            if returns_schema is not None:
                function_schema["returns"] = returns_schema
        entry["function_schema"] = function_schema
        if_exists = getattr(item, "if_exists", None)
        if isinstance(if_exists, str):
            entry["if_exists"] = if_exists
        metadata = getattr(item, "metadata", None)
        if metadata is not None:
            entry["metadata"] = to_json_value(metadata)
        tags = getattr(item, "tags", None)
        if isinstance(tags, list):
            normalized_tags = [tag for tag in tags if isinstance(tag, str)]
            if normalized_tags:
                entry["tags"] = normalized_tags
        entry.update(project_selector_fields(getattr(item, "project", None)))

        preview = getattr(item, "preview", None)
        if isinstance(preview, str):
            entry["preview"] = preview

        entries.append(entry)
    return entries


async def collect_function_event_entries(prompts_registry: Any) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    resolver = Resolver()
    items = prompts_registry if isinstance(prompts_registry, list) else list(prompts_registry)
    for item in items:
        to_definition = getattr(item, "to_function_definition", None)
        if callable(to_definition):
            definition: Any
            signature = inspect.signature(to_definition)
            positional_params = [
                parameter
                for parameter in signature.parameters.values()
                if parameter.kind
                in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                )
            ]
            if len(positional_params) >= 2:
                definition = to_definition(None, resolver)
            elif len(positional_params) == 1:
                definition = to_definition(resolver)
            else:
                definition = to_definition()
            if asyncio.iscoroutine(definition):
                definition = await definition
            normalized = to_json_value(definition)
            if isinstance(normalized, dict):
                if normalized.get("if_exists") is None:
                    normalized.pop("if_exists", None)
                entries.append(
                    {
                        "kind": "function_event",
                        "event": normalized,
                        **project_selector_fields(getattr(item, "project", None)),
                    }
                )

    return entries


async def process_file(file_path: str, import_root: str) -> dict[str, Any]:
    abs_path = os.path.abspath(strip_extended_length_prefix(file_path))
    if import_root not in sys.path:
        sys.path.insert(0, import_root)

    purge_local_modules(import_root, preserve_modules={__name__, "python_runner_common"})
    functions_registry, prompts_registry, parameters_registry, lazy_loader = load_framework_globals()
    clear_registry(functions_registry)
    clear_registry(prompts_registry)
    clear_registry(parameters_registry)

    module_name = import_module_name_from_cwd(import_root, abs_path)
    if module_name is None:
        module_name, extra_paths = resolve_module_info(abs_path)
    else:
        extra_paths = [import_root]
    lazy_ctx = lazy_loader(True) if callable(lazy_loader) else nullcontext()
    with lazy_ctx:
        try:
            import_file(module_name, abs_path, extra_paths)
        except ImportError as exc:
            if not str(exc).startswith("attempted relative import"):
                raise
            raise ImportError(
                f"{exc} while importing {abs_path} as '{module_name}' from {import_root}. "
                "Pass --python-root with the directory that contains your top-level package, "
                f"for example --python-root {os.path.dirname(import_root)}"
            ) from exc
        code_entries = collect_code_entries(functions_registry)
        prompt_event_entries = await collect_function_event_entries(prompts_registry)
        parameter_event_entries = await collect_function_event_entries(parameters_registry)
        entries = [*code_entries, *prompt_event_entries, *parameter_event_entries]
        file_manifest: dict[str, Any] = {
            "source_file": abs_path,
            "entries": entries,
        }
        if code_entries:
            runner_root = os.path.dirname(os.path.abspath(__file__))
            project_root = os.path.abspath(import_root)
            path_rest: list[str] = []
            for path_entry in sys.path:
                if not path_entry:
                    continue
                entry_abs = os.path.abspath(path_entry)
                if entry_abs == project_root:
                    continue
                path_rest.append(entry_abs)
            bundled_sources: list[str] = []
            seen_sources: set[str] = set()
            for source in collect_python_sources(import_root, abs_path):
                source_abs = os.path.abspath(source)
                try:
                    common = os.path.commonpath([source_abs, runner_root])
                except ValueError:
                    common = ""
                if common == runner_root:
                    continue
                try:
                    project_common = os.path.commonpath([source_abs, project_root])
                except ValueError:
                    project_common = ""
                if project_common != project_root:
                    continue
                covered_by_other_path_root = False
                for root in path_rest:
                    try:
                        root_common = os.path.commonpath([source_abs, root])
                    except ValueError:
                        continue
                    if root_common == root:
                        covered_by_other_path_root = True
                        break
                if covered_by_other_path_root and not imported_from_root(project_root, source_abs):
                    continue
                if source_abs in seen_sources:
                    continue
                seen_sources.add(source_abs)
                bundled_sources.append(source_abs)
            for init_source in package_init_sources_for_module(import_root, module_name):
                if init_source in seen_sources:
                    continue
                seen_sources.add(init_source)
                bundled_sources.append(init_source)
            file_manifest["python_bundle"] = {
                "entry_module": module_name,
                "sources": bundled_sources,
            }

    clear_registry(functions_registry)
    clear_registry(prompts_registry)
    clear_registry(parameters_registry)
    return file_manifest


BASELINE_DEPS = ["pydantic", "braintrust", "autoevals", "requests", "openai"]


def resolve_baseline_dep_versions() -> list[str]:
    import importlib.metadata

    pinned: list[str] = []
    for pkg in BASELINE_DEPS:
        try:
            dist = importlib.metadata.distribution(pkg)
            direct_url_path = dist._path / "direct_url.json"
            if direct_url_path.exists():
                with open(direct_url_path) as f:
                    j = json.loads(f.read())
                    if "url" in j:
                        pinned.append(j["url"])
                        continue
            pinned.append(f"{pkg}=={dist.version}")
        except importlib.metadata.PackageNotFoundError:
            pinned.append(pkg)
    return pinned


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=os.getcwd())
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    import_root = os.path.abspath(strip_extended_length_prefix(args.root))
    files = normalize_file_list(args.files)
    if not files:
        raise RuntimeError("functions-runner.py requires at least one input file")

    manifest: dict[str, Any] = {
        "runtime_context": {"runtime": "python", "version": python_version()},
        "files": [],
        "baseline_dep_versions": resolve_baseline_dep_versions(),
    }
    for file_path in files:
        with redirect_stdout(sys.stderr):
            manifest["files"].append(await process_file(file_path, import_root))

    sys.stdout.write(json.dumps(manifest))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        sys.stderr.write(f"{exc}\n")
        sys.exit(1)
