
# 🍋 `pipelime`

[![Documentation Status](https://readthedocs.org/projects/pipelime-python/badge/?version=latest)](https://pipelime-python.readthedocs.io/en/latest/?badge=latest)
[![PyPI version](https://badge.fury.io/py/pipelime-python.svg)](https://badge.fury.io/py/pipelime-python)

<img src="https://raw.githubusercontent.com/eyecan-ai/pipelime-python/main/docs/_static/pipelime_banner.png" width="100%"/>

*If life gives you lemons, use `pipelime`.*

Pipelime is a Python library and command line tool for building data-processing
workflows. Data scientists and machine learning engineers use it to read datasets
from disk, transform them lazily, and write them back; to compose commands into
dataflow graphs; and to give their own packages a ready-made, configurable CLI.
Other projects import it as a foundation for their dataset handling and commands.
Its primary mode of use is `import pipelime` from Python code; the `pipelime` command
exposes the same building blocks, plus a graph runner, from the shell.

Pipelime owns dataset access, sample processing, command and DAG execution, and the
configuration language. It does not train or serve models, schedule jobs on a cluster
or provide a web service or UI. Domain logic lives in the packages built on top of it.

For repository work, start with [AGENTS.md](https://github.com/eyecan-ai/pipelime-python/blob/main/AGENTS.md) and the
[knowledge index](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/knowledge/index.md): source-linked guides, in
[Open Knowledge Format 0.2](https://github.com/GoogleCloudPlatform/open-knowledge-format/blob/main/SPEC.md),
covering architecture, commands, the pydantic layer and development. The user
documentation is on [Read the Docs](https://pipelime-python.readthedocs.io/) (sources in [`docs/`](https://github.com/eyecan-ai/pipelime-python/tree/main/docs)).

Welcome to **pipelime**, a swiss army knife for data processing!

`pipelime` is a full-fledge **framework** for **data science**: read your datasets,
manipulate them and write back to disk.
Then build up your **dataflow** with Piper and manage the configuration with Choixe.
Finally, **embed** your custom commands into the `pipelime` workspace, to act both as dataflow nodes and advanced command line interface.

Maybe too much for you? No worries, `pipelime` is **modular** and you can just take out what you need:
- **data processing scripts**: use the powerful `SamplesSequence` and create your own data processing pipelines, with a simple and intuitive API. Parallelization works out-of-the-box and, moreover, you can easily serialize your pipelines to yaml/json. Integrations with popular frameworks, e.g., [pytorch](https://pytorch.org/), are also provided.
- **easy dataflow**: `Piper` can manage and execute directed acyclic graphs (DAGs), giving back feedback on the progress through sockets or custom callbacks.
- **configuration management**: `Choixe` is a simple and intuitive mini scripting language designed to ease the creation of configuration files with the help of variables, symbol importing, for loops, switch statements, parameter sweeps and more.
- **command line interface**: `pipelime` can remove all the boilerplate code needed to create a beautiful CLI for you scripts and packages. You focus on *what matters* and we provide input parsing, advanced interfaces for complex arguments, automatic help generation, configuration management. Also, any `PipelimeCommand` can be used as a node in a dataflow for free!
- **pydantic tools**: most of the classes in `pipelime` derive from [`pydantic.BaseModel`](https://docs.pydantic.dev/), so we have built some useful tools to, e.g., inspect their structure, auto-generate human-friendly documentation and more (including a TUI to help you writing input data to [deserialize](https://docs.pydantic.dev/usage/models/#helper-functions) any pydantic model).

---

## Scope and interfaces

| Package | Responsibility |
| --- | --- |
| [`pipelime.items`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/items) | One class per data format (images, YAML/JSON/TOML, numpy, pickle, binary, 3D models), loaded on demand. |
| [`pipelime.sequences`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/sequences) | `Sample`, `SamplesSequence` and its sources/pipes (`from_underfolder`, `map`, `filter`, `to_underfolder`, ...), plus multiprocess iteration. |
| [`pipelime.stages`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/stages) | Sample-to-sample transformations, including [albumentations](https://albumentations.ai/) augmentations. |
| [`pipelime.piper`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/piper) | The `PipelimeCommand` base class, DAG model, executors, checkpoints, progress tracking and graph drawing. |
| [`pipelime.commands`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/commands) | Ready-made commands: clone, concatenate, filter, split, validate, run/draw/watch DAGs, and more. |
| [`pipelime.choixe`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/choixe) | The Choixe configuration language and `XConfig`. |
| [`pipelime.cli`](https://github.com/eyecan-ai/pipelime-python/tree/main/pipelime/cli) | The `pipelime` command, help rendering, the TUI, and `PipelimeApp` to reuse the CLI. |

Consumers use pipelime in three ways:

- **Python API**: import sequences, stages and items to write processing scripts, or
  subclass `PipelimeCommand`, `SampleStage` or `SamplesSequence` to add your own.
  PyTorch users can wrap a sequence as a dataset with `SamplesSequence.torch_dataset()`.
- **`pipelime` CLI**: `pipelime list` shows the commands, sequence operators and
  stages; `pipelime help <name>` documents one; `pipelime <command> +option value`
  runs it. Configuration files (`-c`) and context files (`-x`) are processed by Choixe.
  `pipelime run` executes a DAG of commands described in a configuration file.
- **Your own CLI**: a package declares a `PipelimeApp` (or calls `pipelime.cli.run()`)
  and publishes it as a `[project.scripts]` entry point to get the same behavior
  for its commands; see [`docs/advanced/entry_points.md`](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/advanced/entry_points.md).

Pipelime reads and writes files only where the caller points it to: datasets in the
Underfolder format (below), configuration files, and graph drawings. Besides those it
keeps temporary directories (`pipelime-of-<user>-*` in the system temp folder) and
the latest command checkpoints in `~/.pipelime/ckpts`, which `pipelime resume` uses.
There is no database or network service. Command line options are listed by
`pipelime --help`.

## Dependencies and relationships

| Related project | Relationship and scope |
| --- | --- |
| [pydantic](https://docs.pydantic.dev/) 2.10+ | Required runtime. Every command, stage and sequence is a pydantic model; pipelime wraps it to keep the pydantic v1 behavior of pipelime 2 (see [`docs/migration/pydantic_v2.md`](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/migration/pydantic_v2.md)). |
| typer, rich, textual | Required runtime for the CLI, help output and the interactive TUI. |
| numpy, imageio, tifffile, trimesh, albumentations | Required runtime for item decoding and image augmentations. |
| pyzmq, networkx | Required runtime for progress reporting and the DAG model. |
| pygraphviz (`draw` extra) | Optional, draws graphs with Graphviz; needs the system Graphviz libraries. |
| PyTorch | Optional and not declared: only `SamplesSequence.torch_dataset()` imports it. |
| hatch, build, pytest, tox, ruff, pyrefly, Sphinx | Build, test, lint, type-check and documentation tooling, listed in the `build`, `tests`, `dev` and `docs` extras. |

## Installation

Install `pipelime` using pip:

```
pip install pipelime-python
```

pipelime ≥ 3.0 requires pydantic v2 — see [`docs/migration/pydantic_v2.md`](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/migration/pydantic_v2.md) if you upgrade from 2.x.

To be able to *draw* the dataflow graphs, you need the `draw` variant:

```
pip install pipelime-python[draw]
```

> **Warning**
>
> The `draw` variant needs `Graphviz` <https://www.graphviz.org/> installed on your system
> On Linux Ubuntu/Debian, you can install it with:
>
> ```
> sudo apt-get install graphviz graphviz-dev
> ```
>
> Alternatively you can use `conda`
>
> ```
> conda install --channel conda-forge pygraphviz
> ```
>
> Please see the full options at https://github.com/pygraphviz/pygraphviz/blob/main/INSTALL.txt

## Basic Usage

### Underfolder Format

The **Underfolder** format is the preferred `pipelime` dataset formats, i.e., a flexible way to
model and store a generic dataset through **filesystem**.

![](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/images/underfolder.png?raw=true)

An Underfolder **dataset** is a collection of samples. A **sample** is a collection of items.
An **item** is a unitary block of data, i.e., a multi-channel image, a python object,
a dictionary and more.
Any valid underfolder dataset must contain a subfolder named `data` with samples
and items. Also, *global shared* items can be stored in the root folder.

Items are named using the following naming convention:

![](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/images/naming.png?raw=true)

Where:

* `$ID` is the sample index, must be a unique integer for each sample.
* `ITEM` is the item name.
* `EXT` is the item extension.

We currently support many common file formats and others can be added by users:

  * `.png`, `.jpeg/.jpg/.jfif/.jpe`, `.bmp` for images
  * `.tiff/.tif` for multi-page images and multi-dimensional numpy arrays
  * `.yaml/.yml`, `.json` and `.toml/.tml` for metadata
  * `.txt` for numpy 2D matrix notation
  * `.npy` for general numpy arrays
  * `.pkl/.pickle` for picklable python objects
  * `.bin` for generic binary data

Root files follow the same convention but they lack the sample identifier part, i.e., `$ITEM.$EXT`

### Reading an Underfolder Dataset

pipelime provides an intuitive interface to read, manipulate and write Underfolder Datasets.
No complex signatures, weird object iterators, or boilerplate code, you just need a `SamplesSequence`:

```python
    from pipelime.sequences import SamplesSequence

    # Read an underfolder dataset with a single line of code
    dataset = SamplesSequence.from_underfolder('tests/sample_data/datasets/underfolder_minimnist')

    # A dataset behaves like a Sequence
    print(len(dataset))             # the number of samples
    sample = dataset[4]             # get the fifth sample

    # A sample is a mapping
    print(len(sample))              # the number of items
    print(set(sample.keys()))       # the items' keys

    # An item is an object wrapping the actual data
    image_item = sample["image"]    # get the "image" item from the sample
    print(type(image_item))         # <class 'pipelime.items.image_item.PngImageItem'>
    image = image_item()            # actually loads the data from disk (may have been on the cloud as well)
    print(type(image))              # <class 'numpy.ndarray'>
```

### Writing an Underfolder Dataset

You can **write** a dataset by calling the associated operation:

```python
    # Attach a "write" operation to the dataset
    dataset = dataset.to_underfolder('/tmp/my_output_dataset')

    # Now run over all the samples
    dataset.run()

    # You can easily spawn multiple processes if needed
    dataset.run(num_workers=4)
```

### Running an operation from the command line

Every operation is also a command. This clones the first example dataset into a new
folder, reading it with two worker processes (run from the repository root; `out` must
not exist yet):

```bash
pipelime clone +input tests/sample_data/datasets/underfolder_minimnist +output out +grabber 2
```

The result is a new Underfolder dataset in `out/` with the same 20 samples
and the shared items `cfg.yaml`, `numbers.txt` and `pose.txt`. Use `pipelime help clone`
to see all options, and `pipelime list` for the other commands.

### A small pipeline in Python

```python
from pipelime.sequences import SamplesSequence
from pipelime.stages import StageRemap

dataset = (
    SamplesSequence.from_underfolder("tests/sample_data/datasets/underfolder_minimnist")
    .slice(start=0, stop=10)                                              # keep the first 10 samples
    .map(StageRemap(remap={"image": "img"}, remove_missing=False))        # rename an item
    .to_underfolder("out_renamed", exists_ok=True)                        # write while iterating
)
dataset.run()  # nothing is read or written before this call
print(len(dataset), sorted(dataset[0].keys()))
```

Expected result: the `out_renamed/` folder holds ten samples whose image items are
stored as `<id>_img.png`; the printed keys include `img` and no longer `image`.

## Limitations

- Python 3.10 to 3.13 only; pipelime 3 requires pydantic v2 (`pydantic>=2.10,<3`).
- Parallel processing (`num_workers`, the `grabber` option) starts worker processes with
  the `spawn` method. In a script, put the pipeline under `if __name__ == "__main__":`,
  or workers re-run it on import.
- Configuration files can import and call Python code (`$call`, `$model`, `$symbol`).
  Only run configurations you trust.
- `draw` with the Mermaid backend sends the graph to the public `mermaid.ink` service;
  use the Graphviz backend (`draw` extra) to render locally.

## Artifacts and releases

The root [artifact catalog](https://github.com/eyecan-ai/pipelime-python/blob/main/ARTIFACTS.yaml) declares the one deliverable family of
this repository: the `pipelime-python` Python distribution (wheel and source
distribution), which installs the `pipelime` package and CLI. No container image is
published. Generated datasets and drawings are results of running pipelime, not
artifacts.

The tasks in [`Taskfile.yml`](https://github.com/eyecan-ai/pipelime-python/blob/main/Taskfile.yml) (list them with `task --list`) cover the
development workflow:

```bash
task install        # create .venv and install in editable mode with the test extras
task test:tier0     # fast checks, about 25 seconds
task wheel:build    # build the wheel and sdist into dist/
task docs:build     # build the Sphinx documentation
```

`task wheel:push` uploads `dist/` to PyPI and needs `PYPI_API_TOKEN`; CI publishes
from `.github/workflows/release.yml`. Set the token only in your environment, never
in a file. See the [development guide](https://github.com/eyecan-ai/pipelime-python/blob/main/docs/knowledge/development.md) for test tiers
and known documentation-build issues.
