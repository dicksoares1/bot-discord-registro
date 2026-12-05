import ast
import pathlib
import unittest

ROOT=pathlib.Path(__file__).resolve().parents[1]
SOURCE=(ROOT/"vdr442_preview_paineis.py").read_text(encoding="utf-8")
BOT=(ROOT/"bot.py").read_text(encoding="utf-8")

class TestPreviewReal442(unittest.TestCase):
    def test_syntax(self):
        compile(SOURCE,"vdr442_preview_paineis.py","exec")
        compile(BOT,"bot.py","exec")

    def test_user_authorized_and_only_manual_command(self):
        self.assertIn('@bot.command(name="preview_paineis442")', BOT)
        self.assertIn("cargo.id == CARGO_01_ID",BOT)
        self.assertIn("ctx.author.guild_permissions.administrator",BOT)

    def test_components_are_real_discord_py(self):
        import vdr442_preview_paineis as demo
        import discord
        from discord.ui import LayoutView, Container, ActionRow
        self.assertEqual(len(demo._ACOES_442),3)
        for fabrica in (demo.montar_modelo_royal_442,
                        demo.montar_modelo_tatico_442,
                        demo.montar_modelo_minimal_442):
            view=fabrica()
            self.assertIsInstance(view,LayoutView)
            self.assertTrue(view.children)
            self.assertTrue(all(isinstance(c,Container) for c in view.children))
            buttons=[c for c in view.walk_children() if isinstance(c,discord.ui.Button)]
            self.assertEqual(len(buttons),9)
            self.assertEqual(len(set(b.custom_id for b in buttons)),9)
            self.assertEqual(sum(b.style == discord.ButtonStyle.danger for b in buttons),3)
            for button in buttons:
                self.assertFalse(button.disabled)
            components=view.to_components()
            self.assertTrue(components)
            self.assertEqual(len(str(components))>0,True)

    def test_no_original_panel_replacement(self):
        self.assertIn("async def enviar_painel_relatorio_metas():",BOT)
        self.assertIn("class RegistroView(discord.ui.View):",BOT)
        self.assertIn("async def enviar_painel_vendas():",BOT)

if __name__=="__main__":
    unittest.main()
