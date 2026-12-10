# PATCH 043 — testes sem chamada a Groq/Tavily.
import asyncio
import unittest
from vdr442_ia_pesquisa_autonoma import (
    _host_publico_043, _sinal_interno_043, _sinal_web_043,
    _fontes_resultados_043, decidir_pesquisa_043,
)


class TestNavegacao043(unittest.TestCase):
    def test_gatilhos_naturais(self):
        self.assertTrue(_sinal_web_043("442, qual o ultimo update do FiveM?"))
        self.assertTrue(_sinal_web_043("quando sai as noticias do GTA?"))
        self.assertFalse(_sinal_web_043("tu ta de brincadeira mano?"))

    def test_discord_interno_fica_interno(self):
        self.assertTrue(_sinal_interno_043("onde fica minha sala de meta?"))
        self.assertFalse(_sinal_interno_043("como corrigir erro na api do discord?"))

    def test_urls_privadas_bloqueadas(self):
        for url in (
            "http://site.com",
            "https://localhost/",
            "https://127.0.0.1/test",
            "https://10.0.0.1/",
            "https://169.254.169.254/latest/meta-data",
            "https://u:pass@site.com/",
            "https://example.com:8080/",
            "https://site.local/foo",
        ):
            self.assertFalse(_host_publico_043(url), url)
        self.assertTrue(_host_publico_043("https://www.python.org/doc"))

    def test_fontes_filtradas(self):
        dados = {"results": [
            {"url": "https://example.com/a", "title": "Exemplo", "content": "Texto"},
            {"url": "https://localhost/segredo", "content": "nao"},
            {"url": "https://example.com/a", "content": "duplicado"},
        ]}
        fontes = _fontes_resultados_043(dados)
        self.assertEqual(len(fontes), 1)
        self.assertEqual(fontes[0]["titulo"], "Exemplo")

    def test_sem_chave_nao_finge_pesquisa(self):
        resultado = asyncio.run(decidir_pesquisa_043(
            "qual sua opiniao sobre isso", chave_ia="", modelo=""
        ))
        self.assertEqual(resultado, (False, ""))

    def test_pedido_atual_automatico(self):
        resultado = asyncio.run(decidir_pesquisa_043(
            "qual a noticia mais recente sobre GTA 6?", chave_ia="", modelo=""
        ))
        self.assertTrue(resultado[0])


if __name__ == "__main__":
    unittest.main()
