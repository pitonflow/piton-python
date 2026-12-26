import importlib.util
import json
import unittest

from piton import AESGCMCodec, is_encrypted_envelope

HAS_CRYPTO = importlib.util.find_spec("cryptography") is not None


@unittest.skipUnless(HAS_CRYPTO, "cryptography package not installed")
class PitonPythonCodecTest(unittest.TestCase):
    def test_aes_gcm_round_trip_and_key_rotation(self) -> None:
        key_v1 = b"\x11" * 32
        key_v2 = b"\x22" * 32

        codec_v1 = AESGCMCodec("v1", key_v1)
        orig = {"secret": "ssn-123-45", "amount": 99}
        enc = codec_v1.encode(orig)
        self.assertTrue(is_encrypted_envelope(enc))
        self.assertNotIn("ssn-123-45", json.dumps(enc))

        codec_v2 = AESGCMCodec("v2", key_v2, additional_keys={"v1": key_v1})
        self.assertEqual(codec_v2.decode(enc), orig)

        # Plaintext passes through untouched.
        plain = {"plain": True}
        self.assertEqual(codec_v2.decode(plain), plain)


if __name__ == "__main__":
    unittest.main()
