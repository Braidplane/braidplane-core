-- Resolve existing registrations before removing their storage.
BEGIN;
LOCK TABLE public.wishlist_registrations IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.wishlist_registrations) THEN
        RAISE EXCEPTION 'Resolve existing wishlist registrations before applying this migration';
    END IF;
END
$$;
DROP TABLE public.wishlist_registrations;
COMMIT;
