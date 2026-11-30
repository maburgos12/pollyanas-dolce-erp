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
