#!/usr/bin/env python3
"""Exercise helper selection through the real recipe and Makefile, without VMM builds."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
NAMES = {row['name'] for row in json.loads((ROOT/'release/helper-inputs.json').read_text())['helpers']}


class SelectedHelpers(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='selected-helpers-')
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root/'scripts').mkdir()
        shutil.copy2(ROOT/'Makefile', self.root/'Makefile')
        shutil.copy2(ROOT/'scripts/build-e2e-helpers.sh', self.root/'scripts/build-e2e-helpers.sh')
        commands = self.root/'commands'; commands.mkdir()
        # Observe real build invocation boundaries; do not download Go modules
        # or compile a patched Cloud Hypervisor to test selection.
        compiler = commands/'go'
        compiler.write_text("#!/usr/bin/env python3\nimport os,pathlib,struct,sys\n"
            "if os.environ.get('FAIL_COMPILER'): sys.exit(42)\n"
            "args=sys.argv[1:]; path=pathlib.Path(args[args.index('-o')+1])\n"
            "data=bytearray(64); data[:7]=b'\\x7fELF\\x02\\x01\\x01'\n"
            "struct.pack_into('<H',data,18,183 if os.environ['TARGET_ARCH']=='aarch64' else 62)\n"
            "path.parent.mkdir(parents=True,exist_ok=True); path.write_bytes(data); path.chmod(0o755)\n"
            "with open(os.environ['BUILD_LOG'],'a') as log: log.write(path.name+'\\n')\n")
        compiler.chmod(0o755)
        (self.root/'scripts/build-compat-ch.sh').write_text('set -eu\nmkdir -p "$2"\n'
            'go -o "$2/cloud-hypervisor-compat"\n')
        self.log = self.root/'build.log'
        # An enclosing source gate may set GO as a make command-line variable.
        # Recursive make propagates it through MAKEOVERRIDES independently of
        # MAKEFLAGS; this isolated fixture must use its observed fake compiler.
        self.env = {k:v for k,v in os.environ.items() if k not in
                    ('BASH_ENV', 'ENV', 'MAKEFLAGS', 'MFLAGS', 'MAKEOVERRIDES', 'GNUMAKEFLAGS', 'MAKEFILES')}
        # The source gate also prepends a make wrapper that injects its bound
        # Go driver. Only this isolated fixture uses the system tool path;
        # production recipes keep their selected workspace and compiler.
        self.env.update(PATH=str(commands)+os.pathsep+os.defpath,
                        BUILD_LOG=str(self.log), CC=str(compiler))

    def run_recipe(self, selected, arch='x86_64', fail=False):
        output = self.root/'output'
        if output.exists(): shutil.rmtree(output)
        output.mkdir()
        self.log.unlink(missing_ok=True)
        result = subprocess.run(['bash', str(self.root/'scripts/build-e2e-helpers.sh'), arch, str(output), *selected],
                                env=self.env | {'TARGET_ARCH':arch, 'FAIL_COMPILER':'1' if fail else ''},
                                text=True, capture_output=True, timeout=10)
        events = self.log.read_text().splitlines() if self.log.exists() else []
        return result, {p.name for p in output.iterdir()}, events

    def test_each_selected_helper_builds_once_on_both_architectures(self):
        for arch in ('x86_64', 'aarch64'):
            for name in sorted(NAMES):
                with self.subTest(arch=arch, helper=name):
                    result, files, events = self.run_recipe([name], arch)
                    self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
                    self.assertEqual(files, {name})
                    self.assertEqual(events, [name])

    def test_legacy_two_arguments_build_the_complete_inventory(self):
        result, files, events = self.run_recipe([])
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(files, NAMES)
        self.assertCountEqual(events, NAMES)

    def test_unknown_duplicate_and_bad_architecture_fail_before_building(self):
        for selected, arch in ((['unknown'], 'x86_64'), (['memorycompare']*2, 'x86_64'), ([], 'invalid')):
            result, files, events = self.run_recipe(selected, arch)
            self.assertEqual(result.returncode, 2)
            self.assertEqual((files, events), (set(), []))

    def test_build_failure_is_propagated_without_later_compilation(self):
        result, files, events = self.run_recipe(['memorycompare', 'cloud-hypervisor-compat'], fail=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((files, events), (set(), []))


if __name__ == '__main__': unittest.main()
