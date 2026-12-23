"""Shell completion for the rayferry command, made from its own parser, so it never falls behind
its options: `eval "$(rayferry completion bash)"` (or zsh), or `rayferry completion fish | source`.
"""

from __future__ import annotations

import argparse
import shlex

SHELLS = ("bash", "zsh", "fish")


def script(parser: argparse.ArgumentParser, shell: str) -> str:
    """The completion script for shell: commands, each one's options, and their choices."""
    sub = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    commands = {name: [a for a in p._actions if a.option_strings]
                for name, p in sub.choices.items()}
    places = {name: " ".join(str(c) for a in p._actions if not a.option_strings and a.choices
                             for c in a.choices) for name, p in sub.choices.items()}
    if shell == "fish":
        return _fish(commands, places)
    zsh = "autoload -U +X bashcompinit && bashcompinit\n" if shell == "zsh" else ""
    return zsh + _bash(commands, places)


def _bash(commands: dict[str, list[argparse.Action]], places: dict[str, str]) -> str:
    flags, values = [], []
    for name, actions in commands.items():
        every = " ".join(s for a in actions for s in a.option_strings)
        flags.append(f"    {name}) opts={shlex.quote(every)} pos={shlex.quote(places[name])} ;;")
        values += [f"    {name}:{s}) COMPREPLY=($(compgen -W "
                   f"{shlex.quote(' '.join(map(str, a.choices)))} -- \"$cur\")); return ;;"
                   for a in actions if a.choices for s in a.option_strings]
    nl = "\n"
    return f"""_rayferry() {{
  local cur=${{COMP_WORDS[COMP_CWORD]}} prev=${{COMP_WORDS[COMP_CWORD-1]}} opts="" pos=""
  # --overwrite=if: bash splits it at "=", into --overwrite, = and if
  if [[ $cur == "=" ]]; then cur=""
  elif [[ $prev == "=" ]]; then prev=${{COMP_WORDS[COMP_CWORD-2]}}; fi
  if [ "$COMP_CWORD" -eq 1 ]; then
    COMPREPLY=($(compgen -W {shlex.quote(' '.join([*commands, '--version', '--help']))} -- "$cur"))
    return
  fi
  case "${{COMP_WORDS[1]}}:$prev" in
{nl.join(values)}
  esac
  case "${{COMP_WORDS[1]}}" in
{nl.join(flags)}
  esac
  if [[ $cur == -* ]]; then COMPREPLY=($(compgen -W "$opts" -- "$cur"))
  elif [[ -n $pos ]]; then COMPREPLY=($(compgen -W "$pos" -- "$cur"))
  else COMPREPLY=($(compgen -f -- "$cur")); fi
}}
complete -o filenames -F _rayferry rayferry
"""


def _fish(commands: dict[str, list[argparse.Action]], places: dict[str, str]) -> str:
    lines = [f"complete -c rayferry -n __fish_use_subcommand -a {shlex.quote(' '.join(commands))}"]
    for name, actions in commands.items():
        if places[name]:
            lines.append(f"complete -c rayferry -n '__fish_seen_subcommand_from {name}' -xa "
                         f"{shlex.quote(places[name])}")
        for a in actions:
            spec = " ".join(f"-l {s[2:]}" if s.startswith("--") else f"-s {s[1:]}"
                            for s in a.option_strings)
            said = (a.help or "").replace("%(default)s", str(a.default)).split(";")[0][:70]
            takes = f" -xa {shlex.quote(' '.join(map(str, a.choices)))}" if a.choices else (
                " -r" if a.nargs != 0 else "")
            lines.append(f"complete -c rayferry -n '__fish_seen_subcommand_from {name}' {spec}"
                         f"{takes} -d {shlex.quote(said)}")
    return "\n".join(lines) + "\n"
