-- Executar no SQL Editor como administrador. ATENCAO: permite envio publico de ciclos validados via RPC; qualquer portador da chave anon pode enviar.
BEGIN;
-- Nenhuma permissao direta de tabela e concedida.
CREATE OR REPLACE FUNCTION public.registrar_torque_mola_apk(
 p_ciclo_id uuid, p_numero_serie text, p_dados_torque jsonb, p_realizado_em timestamptz
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = '' AS $$
DECLARE i integer; ponto jsonb;
BEGIN
 IF p_numero_serie IS NULL OR btrim(p_numero_serie) !~ '^[A-Za-z0-9]{1,40}$' OR p_ciclo_id IS NULL OR p_realizado_em IS NULL OR p_realizado_em > now() + interval '5 minutes' THEN
  RAISE EXCEPTION 'Identificacao ou data invalida';
 END IF;
 IF jsonb_typeof(p_dados_torque->'pontos') IS DISTINCT FROM 'object' THEN RAISE EXCEPTION 'Pontos ausentes'; END IF;
 FOR i IN 1..8 LOOP
  ponto := p_dados_torque->'pontos'->('P'||i);
  IF ponto->>'status' IS DISTINCT FROM 'OK' OR jsonb_typeof(ponto->'torque') IS DISTINCT FROM 'number' THEN
   RAISE EXCEPTION 'Ponto % nao aprovado ou sem torque',i;
  END IF;
  IF (ponto->>'torque')::numeric <= 0 THEN RAISE EXCEPTION 'Torque invalido em P%',i; END IF;
 END LOOP;
 RETURN public.registrar_torque_mola(p_ciclo_id,btrim(p_numero_serie),p_dados_torque,p_realizado_em);
END;
$$;
REVOKE ALL ON FUNCTION public.registrar_torque_mola_apk(uuid,text,jsonb,timestamptz) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.registrar_torque_mola_apk(uuid,text,jsonb,timestamptz) TO anon, authenticated;
COMMIT;
