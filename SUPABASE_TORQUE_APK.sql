-- Executar no SQL Editor como administrador. Não habilita acesso anon.
BEGIN;
CREATE TABLE IF NOT EXISTS public.torque_mola_acessos (
 user_id uuid PRIMARY KEY REFERENCES auth.users(id) ON DELETE CASCADE
);
ALTER TABLE public.torque_mola_acessos ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.torque_mola_acessos FROM PUBLIC, anon, authenticated;
-- A função original continua restrita a service_role.
CREATE OR REPLACE FUNCTION public.registrar_torque_mola_apk(
 p_ciclo_id uuid, p_numero_serie text, p_dados_torque jsonb, p_realizado_em timestamptz
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = '' AS $$
DECLARE i integer; ponto jsonb;
BEGIN
 IF auth.uid() IS NULL OR NOT EXISTS (SELECT 1 FROM public.torque_mola_acessos WHERE user_id=auth.uid()) THEN
  RAISE EXCEPTION 'Acesso torqueadeira nao autorizado' USING ERRCODE='42501';
 END IF;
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
GRANT EXECUTE ON FUNCTION public.registrar_torque_mola_apk(uuid,text,jsonb,timestamptz) TO authenticated;
COMMIT;
-- Depois de criar uma conta exclusiva no Authentication (Auto Confirm):
-- INSERT INTO public.torque_mola_acessos(user_id)
-- SELECT id FROM auth.users WHERE email='torqueadeira.mola@iberoequipamentos.com.br'
-- ON CONFLICT DO NOTHING;
