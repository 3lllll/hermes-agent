import unittest
from gateway.conversation_identity import canonical_conversation_id
class WeixinConversationIdentityTests(unittest.TestCase):
    def test_canonical_identity_contract(self):
        for value in ('weixin:abc','abc',' weixin:abc '): self.assertEqual(canonical_conversation_id(channel='weixin',conversation_id=value),'abc')
        with self.assertRaises(ValueError): canonical_conversation_id(channel='weixin',conversation_id='weixin: ')
