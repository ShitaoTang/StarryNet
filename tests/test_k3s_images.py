from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from starrynet.k3s_images import _import_images


class OfflineImages(TestCase):
    tag = 'localhost/analysis:v1'
    digest = 'sha256:' + 'a' * 64
    images = {'analysis.tar': tag + '@' + digest}
    unpacked = f'{tag} manifest {digest} complete 1MiB true\n'

    def test_pins_verified_image_for_idle_migration_targets(self):
        for cached in (True, False):
            with self.subTest(cached=cached), TemporaryDirectory() as root, patch('starrynet.k3s_images.subprocess') as ctr:
                if not cached:
                    (Path(root) / 'analysis.tar').touch()
                ctr.check_output.side_effect = [self.unpacked] if cached else ['', self.unpacked]
                _import_images(('ctr',), 'overlayfs', self.images, Path(root))
                commands = [call.args[0] for call in ctr.run.call_args_list]
                self.assertEqual([c[2] for c in commands], ['label'] if cached else ['import', 'label'])
                self.assertEqual(commands[-1], ('ctr', 'images', 'label', self.tag, 'io.cri-containerd.pinned=pinned'))
                self.assertTrue(ctr.run.call_args.kwargs['check'])

    def test_never_pins_a_different_manifest(self):
        with TemporaryDirectory() as root, patch('starrynet.k3s_images.subprocess') as ctr:
            (Path(root) / 'analysis.tar').touch()
            ctr.check_output.return_value = self.unpacked.replace(self.digest, 'sha256:' + 'b' * 64)
            with self.assertRaisesRegex(RuntimeError, 'not fully unpacked'):
                _import_images(('ctr',), 'native', self.images, Path(root))
            self.assertEqual([call.args[0][2] for call in ctr.run.call_args_list], ['import'])
