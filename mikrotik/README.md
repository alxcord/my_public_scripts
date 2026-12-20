# Lista de bloqueio DNS para MikroTik

Arquivo `bloqueio.txt` lido pelo recurso adlist do RouterOS 7 (versao 7.15 ou mais nova). O MikroTik responde 0.0.0.0 (IPv4) e :: (IPv6) para cada dominio da lista, e o aparelho que consultou nao carrega o anuncio ou a telemetria.

## Formato do arquivo

- Um dominio por linha, em letras minusculas.
- Linhas que comecam com `#` sao comentarios.
- Curinga (`*.exemplo.com`) nao funciona.
- O adlist nao cobre subdominios. Bloquear `exemplo.com` nao bloqueia `ads.exemplo.com`. Cada subdominio entra numa linha propria.

## Configuracao no MikroTik

```
/ip dns set allow-remote-requests=yes cache-size=8192
/ip dns adlist add url=https://raw.githubusercontent.com/alxcord/my_public_scripts/master/mikrotik/bloqueio.txt
/ip dns adlist print
```

O campo `name-count` mostra quantos dominios foram carregados e o `match-count` quantas consultas foram bloqueadas.

## Atualizacao

O MikroTik confere mudancas na lista a cada 4 horas. Para aplicar na hora:

```
/ip dns adlist reload
```

## Bloquear um dominio com todos os subdominios

Use uma entrada estatica em vez do adlist. Ela responde como nome inexistente:

```
/ip dns static add name=exemplo.com type=NXDOMAIN match-subdomain=yes comment="bloqueio"
```

## Liberar um dominio da lista

Uma entrada FWD envia a consulta para os servidores normais:

```
/ip dns static add name=exemplo.com type=FWD
```

## Testar a partir de um PC Windows

```
Resolve-DnsName exemplo.com -Server IP_DO_MIKROTIK
```

Dominio bloqueado pelo adlist retorna 0.0.0.0 e ::. Dominio bloqueado por entrada estatica NXDOMAIN retorna erro de nome inexistente.

Referencia: https://manual.mikrotik.com/docs/network-management/dns
