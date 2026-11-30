from unittest import TestCase

from orquestacion.services.weekly_hours import compile_reply, weekly_candidate


class WeeklyHoursTests(TestCase):
    def test_recurring_scope_and_dated_scope_are_distinct(self):
        self.assertTrue(weekly_candidate('Plaza Nío a diario de 11 a 9'))
        self.assertTrue(weekly_candidate('Matriz abre los martes y jueves de 9 a 7'))
        for text in ('Leyva abre hoy de 9 a 7', 'Leyva de lunes a sábado esta semana abre de 9 a 7',
                     'Matriz del 23 al 29, los domingos cerrado'):
            with self.subTest(text=text):
                self.assertFalse(weekly_candidate(text))

    def test_ambiguous_clock_requires_clarification(self):
        clause = 'todos los días de 8 a 10'
        with self.assertRaisesRegex(ValueError, 'horas ambiguas'):
            compile_reply('Leyva ' + clause, {
                'branch': 'Leyva', 'groups': [{'days': 'todos los días', 'clause': clause}],
            })

    def test_omitting_a_closed_day_or_inventing_a_time_is_rejected(self):
        clause = 'toda la semana de 09:00 a 19:30'
        text = 'Leyva ' + clause + ' menos los domingos cerrado'
        for extracted in (clause, clause.replace('19:30', '18:00')):
            with self.subTest(extracted=extracted), self.assertRaises(ValueError):
                compile_reply(text, {
                    'branch': 'Leyva', 'groups': [{'days': 'toda la semana', 'clause': extracted}],
                })
        reply = {'branch': 'Leyva', 'groups': [
            {'days': 'toda la semana', 'clause': clause},
            {'days': 'los domingos', 'clause': 'los domingos cerrado'},
        ]}
        rules = compile_reply(text, reply)
        self.assertEqual(rules[0][0], list(range(6)))
        self.assertEqual(rules[1], ([6], {'closed_all_day': True, 'time_windows': []}))

    def test_blocks_cannot_be_paired_across_other_days_or_drop_meridiem(self):
        cases = (
            ('Leyva lunes 09:00 a 19:00 y domingo 10:00 a 18:00',
             [{'days': 'domingo', 'clause': '09:00 a 19:00'},
              {'days': 'lunes', 'clause': '10:00 a 18:00'}]),
            ('Leyva todos los días 9:00 a 7:30 am',
             [{'days': 'todos los días', 'clause': '9:00 a 7:30'}]),
        )
        for text, groups in cases:
            with self.subTest(text=text), self.assertRaises(ValueError):
                compile_reply(text, {'branch': 'Leyva', 'groups': groups})


    def test_model_can_omit_connecting_words_without_changing_the_source_hours(self):
        text = 'Matriz de lunes a jueves de 8 am a 6 pm, viernes de 10 am a 4 pm y los domingos cerrado'
        groups = [
            {'days': 'lunes a jueves', 'clause': 'lunes a jueves 8 am a 6 pm'},
            {'days': 'viernes', 'clause': 'viernes 10 am a 4 pm'},
            {'days': 'domingos', 'clause': 'domingos cerrado'},
        ]
        rules = compile_reply(text, {'branch': 'Matriz', 'groups': groups})
        self.assertEqual([days for days, _ in rules], [[0, 1, 2, 3], [4], [6]])
        self.assertEqual(rules[0][1]['time_windows'], [{'open': '08:00', 'close': '18:00'}])
        self.assertTrue(rules[2][1]['closed_all_day'])
