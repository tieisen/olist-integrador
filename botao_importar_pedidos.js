var query = getQuery();
query.setParam("CODUSU", getUsuarioLogado());
query.nativeSelect("select count(*) val from tgfcer where tgfcer.chave = {CODUSU} and tgfcer.codregra = 23 and tgfcer.ativo = 'S' ");
while (query.next()) {
    var usuarioTodasEmpresas = query.getInt("VAL");
}

query.setParam("CODUSU", getUsuarioLogado());
query.nativeSelect("select nvl(codemp,0) codemp from tsiusu where tsiusu.codusu = {CODUSU}");
while (query.next()) {
    var empresaUsuario = query.getInt("CODEMP");
}

var validarEmpresaCodigo = (Number(getParam("Empresa")) === 1) ? 1 :
                           (Number(getParam("Empresa")) === 2) ? 4 :
                           (Number(getParam("Empresa")) === 3) ? 3 : 0;

var empresaCodigo = (Number(getParam("Empresa")) === 1) ? 31 :
                    (Number(getParam("Empresa")) === 2) ? 21 :
                    (Number(getParam("Empresa")) === 3) ? 31423 : 0;

var empresaParceiro = (Number(getParam("Empresa")) === 1) ? 65 :
                      (Number(getParam("Empresa")) === 2) ? 6681 :
                      (Number(getParam("Empresa")) === 3) ? 31423 : 0;

var empresaNome = (empresaCodigo === 31) ? "Storya" :
                  (empresaCodigo === 21) ? "Outbeauty" :
                  (empresaCodigo === 31423) ? "Compre Batom" : "";

query.setParam("CODEMP", validarEmpresaCodigo);
query.setParam("CODPARC", empresaParceiro);
query.nativeSelect("select COUNT(*) qtd from tgfcab where tgfcab.codemp = {CODEMP} and tgfcab.codparc = {CODPARC} and tgfcab.pendente = 'S' and tgfcab.tipmov = 'P' and TGFCAB.STATUSNOTA = 'L'");
while (query.next()) {
    var temPendencia = query.getInt("qtd");
}

// Notas com erro (CODTIPOPER 1419, STATUSNFE 'V') nos últimos 7 dias - mesma regra da ação agendada (temNotaComErro)
var qtdNotasComErro = 0;
var listaNotasComErro = [];
query.setParam("CODEMP", validarEmpresaCodigo);
query.nativeSelect(
    "select distinct cab.nunota " +
    "from tgfcab cab " +
    "join tgfvar var on var.nunota = cab.nunota " +
    "where cab.codtipoper = 1419 " +
    "and cab.statusnfe = 'V' " +
    "and cab.codemp = {CODEMP} " +
    "and cab.dtneg between trunc(sysdate) - 7 and trunc(sysdate) " +
    "order by cab.nunota"
);

while (query.next()) {
    qtdNotasComErro++;
    listaNotasComErro.push(query.getInt("NUNOTA"));
}

if (usuarioTodasEmpresas === 0 && empresaUsuario !== validarEmpresaCodigo) {
    mostraErro("Usuário sem permissão para importar pedidos da empresa " + empresaNome);
} else if (temPendencia>0) {
    mostraErro("\n<b>:::IMPORTAÇÃO INTERROMPIDA:::</b>\nExistem "+temPendencia+" pedidos pendentes para " + empresaNome + "!\n\n- Se ainda não foi faturado no Olist => use a opção <b>Olist - Anular Importação</b> e depois importe novamente.\n\n- Se já foi faturado no Olist e só está pendente no Sankhya => usa opção <b>Olist - Reprocessar Faturamento SNK</b> e verifique o erro retornado.");
} else if (qtdNotasComErro > 0) {
    mostraErro("\n<b>:::IMPORTAÇÃO INTERROMPIDA:::</b>\nExistem " + qtdNotasComErro + " notas com erro para " + empresaNome + " nos últimos 7 dias!\n\nNunotas: " + listaNotasComErro.join(", ") + "\n\nCorrija ou trate essas notas antes de importar novamente.");
} else {
    confirmar("Importar pedidos Olist", "Deseja importar os pedidos da empresa " + empresaNome + "?", 1);
    var JavaImporter = new JavaImporter(
        java.net.URL,
        java.net.HttpURLConnection,
        java.io.OutputStreamWriter,
        java.io.BufferedReader,
        java.io.InputStreamReader
    );

    with (JavaImporter) {
        var link = 'http://192.168.0.19:8180';
        var body = '{"codemp":' + empresaCodigo + '}';

        if (link && body) {
            var url = link + "/pedidos/integrar-lote";

            try {
                var urlObj = new URL(url);
                var connection = urlObj.openConnection();
                connection.setRequestMethod("POST");
                connection.setRequestProperty("Content-Type", "application/json");
                connection.setDoOutput(true);

                var os = connection.getOutputStream();
                var osWriter = new OutputStreamWriter(os, "UTF-8");
                osWriter.write(body);
                osWriter.flush();
                osWriter.close();
                os.close();

                var responseCode = connection.getResponseCode();

                var inputStream = (responseCode >= 400) ? connection.getErrorStream() : connection.getInputStream();
                if (inputStream === null) {
                    throw new Error("Resposta nula, código de resposta: " + responseCode);
                }

                var br = new BufferedReader(new InputStreamReader(inputStream, "UTF-8")); // Usar inputStream correto
                var responseLine;
                var response = '';
                while ((responseLine = br.readLine()) != null) {
                    response += responseLine;
                }
                br.close();

                var respostaJson = JSON.parse(response);

                if (respostaJson.length === 0) {
                    mensagem = "Nenhum item com saldo no estoque de E-commerce para a empresa " + empresaNome;
                } else {
                    query.setParam("EMPRESA", empresaNome);
                    query.update("delete from AD_OLISTRELPEDIDOS where id > -1 and empresa = {EMPRESA}");

                    for (var i = 0; i < respostaJson.length; i++) {
                        var dados = respostaJson[i].dados;
                        for (var j = 0; j < dados.length; j++) {
                            var relatorio = novaLinha("AD_OLISTRELPEDIDOS");
                            relatorio.setCampo("EMPRESA", empresaNome);
                            relatorio.setCampo("ECOMMERCE", respostaJson[i].ecommerce);
                            relatorio.setCampo("CODPROD", dados[j].Produto);
                            relatorio.setCampo("DESCRICAO", dados[j]["Descrição"]);
                            relatorio.setCampo("QTD", dados[j]["Qtd. solicitada"]);
                            relatorio.setCampo("UND", dados[j].Unidade);
                            relatorio.setCampo("QTDSALDO", dados[j]["Saldo no E-commerce"]);
                            relatorio.save();
                        }
                    }

                    var factory = javaStaticMethod('br.com.sankhya.modelcore.PlatformServiceFactory', 'getInstance', null, null);
                    var reportService = factory.lookupService('@core:report.service');
                    reportService.set('nurfe', 287);
                    reportService.set('printer.name', '?');
                    var params = {}; //parametros de execução do relatório
                    params['CODEMP'] = validarEmpresaCodigo;
                    reportService.set('report.params', params);
                    reportService.execute();
                }
            } catch (e) {
                mostraErro("Erro importar pedidos da empres " + empresaNome + ". Erro: " + e.message);
            }
        } else {
            mostraErro("Erro: Dados insuficientes.");
        }
    }
}