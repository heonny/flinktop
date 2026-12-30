//! Where the vertices of a job graph go: a stage for each step of the flow, from left to
//! right, and a place in it from the top.

use std::collections::BTreeSet;

/// The lines a card takes with the empty one under it. Cards start at a multiple of it.
pub const CARD_PITCH: usize = 5;
/// The line of a card that its output leaves on.
pub const OUT_LINE: usize = 1;
/// Where a passing line runs that cannot go straight on: on the first line of an empty
/// card's place, or in the middle of it. Never on the lines where a card has lines of its
/// own.
const PASS_LINES: [usize; 2] = [0, 3];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Vertex(usize),
    /// The output of this vertex on its way to a consumer in a later stage.
    Pass(usize),
}

/// A line from a slot to one in the next stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Link {
    /// The stage it leaves.
    pub stage: usize,
    pub from_row: usize,
    pub to_row: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Up,
    Down,
    /// To what the vertex reads from.
    Left,
    /// To what reads from the vertex.
    Right,
}

#[derive(Debug, Default)]
pub struct Dag {
    /// The slots of each stage from the top.
    pub stages: Vec<Vec<Slot>>,
    pub links: BTreeSet<Link>,
    /// For each slot the line it is on: the top of a card, or the passing line.
    tops: Vec<Vec<usize>>,
    /// Stage and row by vertex.
    places: Vec<(usize, usize)>,
    inputs: Vec<Vec<usize>>,
}

impl Dag {
    /// `inputs` lists each vertex's inputs by index. Only those before the vertex count,
    /// as Flink sorts the vertices topologically; that also rules out a cycle.
    pub fn new(inputs: &[BTreeSet<usize>]) -> Self {
        let inputs: Vec<Vec<usize>> = (0..)
            .zip(inputs)
            .map(|(vertex, inputs)| inputs.iter().copied().filter(|i| *i < vertex).collect())
            .collect();
        let mut stage_of = vec![0; inputs.len()];
        for (vertex, inputs) in inputs.iter().enumerate() {
            let after = inputs.iter().map(|input| stage_of[*input] + 1).max();
            stage_of[vertex] = after.unwrap_or(0);
        }
        // The last stage the output of each vertex passes on its way.
        let mut passes_until = stage_of.clone();
        for (vertex, inputs) in inputs.iter().enumerate() {
            for input in inputs {
                passes_until[*input] = passes_until[*input].max(stage_of[vertex] - 1);
            }
        }
        let depth = stage_of.iter().max().map_or(0, |last| last + 1);
        let mut stages = vec![Vec::new(); depth];
        for vertex in 0..inputs.len() {
            stages[stage_of[vertex]].push(Slot::Vertex(vertex));
            let passed = stage_of[vertex] + 1..=passes_until[vertex];
            for slots in &mut stages[passed] {
                slots.push(Slot::Pass(vertex));
            }
        }

        let feeders = |slot: Slot, stage: usize| -> Vec<Slot> {
            let from = |input: usize| {
                if stage_of[input] + 1 == stage {
                    Slot::Vertex(input)
                } else {
                    Slot::Pass(input)
                }
            };
            match slot {
                Slot::Vertex(vertex) => inputs[vertex].iter().map(|input| from(*input)).collect(),
                Slot::Pass(vertex) => vec![from(vertex)],
            }
        };
        let mut links = BTreeSet::new();
        let first = stages.first().map_or(0, Vec::len);
        let mut tops: Vec<Vec<usize>> = vec![(0..first).map(|row| row * CARD_PITCH).collect()];
        for stage in 1..depth {
            let (before, rest) = stages.split_at_mut(stage);
            let before = &before[stage - 1];
            let before_tops = &tops[stage - 1];
            let rows = |slot: Slot| -> Vec<usize> {
                let row = |feeder| before.iter().position(|slot| *slot == feeder);
                feeders(slot, stage).into_iter().filter_map(row).collect()
            };
            let out_line = |row: usize| match before[row] {
                Slot::Vertex(_) => before_tops[row] + OUT_LINE,
                Slot::Pass(_) => before_tops[row],
            };
            // ponytail: one pass that puts a slot near what feeds it. Sweeping back and
            // forth would cross fewer lines in a wide graph.
            let average = |slot: &Slot| {
                let rows = rows(*slot);
                rows.iter().map(|row| out_line(*row)).sum::<usize>() as f64
                    / rows.len().max(1) as f64
            };
            // On a tie the vertices come first, so that a passing line runs under them.
            let is_pass = |slot: &Slot| matches!(slot, Slot::Pass(_));
            rest[0].sort_by(|a, b| {
                let by_feeders = average(a).total_cmp(&average(b));
                by_feeders.then(is_pass(a).cmp(&is_pass(b)))
            });
            let mut next_free = 0;
            let mut placed = Vec::new();
            for (to_row, slot) in rest[0].iter().enumerate() {
                let rows = rows(*slot);
                let top = match slot {
                    Slot::Vertex(_) => {
                        // Level with a card that feeds it, so that this line is straight;
                        // else with a passing line that does.
                        let level = |wants_card: bool| {
                            let is_wanted = |row: &&usize| {
                                matches!(before[**row], Slot::Vertex(_)) == wants_card
                            };
                            let tops = rows.iter().filter(is_wanted).map(|row| out_line(*row));
                            tops.filter(|line| line % CARD_PITCH == OUT_LINE)
                                .map(|line| line - OUT_LINE)
                                .filter(|top| *top >= next_free)
                                .min()
                        };
                        let top = level(true).or_else(|| level(false));
                        let top = top.unwrap_or(next_free.next_multiple_of(CARD_PITCH));
                        next_free = top + CARD_PITCH;
                        top
                    }
                    Slot::Pass(_) => {
                        let straight = rows.first().map(|row| out_line(*row));
                        let line =
                            straight
                                .filter(|line| *line >= next_free)
                                .unwrap_or_else(|| {
                                    let is_free =
                                        |line: &usize| PASS_LINES.contains(&(line % CARD_PITCH));
                                    (next_free..).find(is_free).unwrap_or(next_free)
                                });
                        // An empty line under it.
                        next_free = line + 2;
                        line
                    }
                };
                placed.push(top);
                links.extend(rows.into_iter().map(|from_row| Link {
                    stage: stage - 1,
                    from_row,
                    to_row,
                }));
            }
            tops.push(placed);
        }

        let mut places = vec![(0, 0); inputs.len()];
        for (stage, slots) in stages.iter().enumerate() {
            for (row, slot) in slots.iter().enumerate() {
                if let Slot::Vertex(vertex) = slot {
                    places[*vertex] = (stage, row);
                }
            }
        }
        Self {
            stages,
            links,
            tops,
            places,
            inputs,
        }
    }

    /// Stage and row of a vertex.
    pub fn place(&self, vertex: usize) -> Option<(usize, usize)> {
        self.places.get(vertex).copied()
    }

    /// The line a slot is on: the top of a card, or the passing line.
    pub fn top(&self, stage: usize, row: usize) -> usize {
        self.tops[stage][row]
    }

    /// The line a slot's output leaves on.
    pub fn out_line(&self, stage: usize, row: usize) -> usize {
        match self.stages[stage][row] {
            Slot::Vertex(_) => self.top(stage, row) + OUT_LINE,
            Slot::Pass(_) => self.top(stage, row),
        }
    }

    /// How many cards high the graph is.
    pub fn rows(&self) -> usize {
        let last = self.tops.iter().filter_map(|tops| tops.last()).max();
        last.map_or(0, |last| last / CARD_PITCH + 1)
    }

    /// The vertex a key leads to from `from`, if there is one that way. Left and right
    /// follow the lines where there are any, and else lead to the nearest stage with a
    /// vertex, so that every vertex can be reached.
    pub fn step(&self, from: usize, direction: Direction) -> Option<usize> {
        let (stage, row) = self.place(from)?;
        let forward = match direction {
            Direction::Up | Direction::Down => {
                let slots = &self.stages[stage];
                let vertex = |slot: &Slot| match slot {
                    Slot::Vertex(vertex) => Some(*vertex),
                    Slot::Pass(_) => None,
                };
                return if direction == Direction::Down {
                    slots[row + 1..].iter().find_map(vertex)
                } else {
                    slots[..row].iter().rev().find_map(vertex)
                };
            }
            Direction::Left => false,
            Direction::Right => true,
        };
        let nearest = |vertices: Vec<usize>| {
            let distance = |vertex: &usize| {
                let (other_stage, other_row) = self.places[*vertex];
                let apart = self
                    .top(other_stage, other_row)
                    .abs_diff(self.top(stage, row));
                (other_stage.abs_diff(stage), apart)
            };
            vertices.into_iter().min_by_key(distance)
        };
        let linked: Vec<usize> = if forward {
            let reads_it = |vertex: &usize| self.inputs[*vertex].contains(&from);
            (0..self.inputs.len()).filter(reads_it).collect()
        } else {
            self.inputs[from].clone()
        };
        nearest(linked).or_else(|| {
            let is_that_way = |vertex: &usize| {
                let other = self.places[*vertex].0;
                if forward {
                    other > stage
                } else {
                    other < stage
                }
            };
            nearest((0..self.inputs.len()).filter(is_that_way).collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Slot::{Pass, Vertex};
    use super::*;

    fn dag(inputs: &[&[usize]]) -> Dag {
        let inputs: Vec<BTreeSet<usize>> = inputs
            .iter()
            .map(|inputs| inputs.iter().copied().collect())
            .collect();
        Dag::new(&inputs)
    }

    fn links(dag: &Dag) -> Vec<(usize, usize, usize)> {
        let link = |link: &Link| (link.stage, link.from_row, link.to_row);
        dag.links.iter().map(link).collect()
    }

    #[test]
    fn puts_a_chain_in_one_row() {
        let dag = dag(&[&[], &[0], &[1]]);
        assert_eq!(dag.stages, [[Vertex(0)], [Vertex(1)], [Vertex(2)]]);
        assert_eq!(links(&dag), [(0, 0, 0), (1, 0, 0)]);
    }

    #[test]
    fn stacks_the_branches_of_a_diamond() {
        let dag = dag(&[&[], &[0], &[0], &[1, 2]]);
        assert_eq!(
            dag.stages,
            [vec![Vertex(0)], vec![Vertex(1), Vertex(2)], vec![Vertex(3)]]
        );
        assert_eq!(links(&dag), [(0, 0, 0), (0, 0, 1), (1, 0, 0), (1, 1, 0)]);
        assert_eq!(dag.place(2), Some((1, 1)));
        assert_eq!(dag.rows(), 2);
    }

    fn tops(dag: &Dag) -> Vec<Vec<usize>> {
        let stage = |(stage, slots): (usize, &Vec<Slot>)| {
            (0..slots.len()).map(|row| dag.top(stage, row)).collect()
        };
        dag.stages.iter().enumerate().map(stage).collect()
    }

    #[test]
    fn keeps_a_flow_level_and_leads_what_passes_it_straight_on() {
        // 1 feeds 2, which feeds 3; 0 feeds them both, and 3 past the stage of 2.
        let dag = dag(&[&[], &[], &[0, 1], &[0, 2]]);
        assert_eq!(
            dag.stages,
            [
                vec![Vertex(0), Vertex(1)],
                vec![Pass(0), Vertex(2)],
                vec![Vertex(3)]
            ]
        );
        // The passing line leaves the first card on its output line; the cards stay level
        // with the second.
        assert_eq!(tops(&dag), [vec![0, 5], vec![1, 5], vec![5]]);
        assert_eq!(dag.rows(), 2);
    }

    #[test]
    fn leads_a_line_under_the_card_that_is_in_its_way() {
        let dag = dag(&[&[], &[0], &[0, 1]]);
        assert_eq!(tops(&dag), [vec![0], vec![0, 5], vec![0]]);
        // Two lines share the place of one card.
        let dag = self::dag(&[&[], &[], &[0], &[0, 1, 2]]);
        assert_eq!(dag.stages[1], [Vertex(2), Pass(0), Pass(1)]);
        assert_eq!(tops(&dag)[1], [0, 5, 8]);
    }

    #[test]
    fn leads_a_line_past_the_stages_it_skips() {
        // 0 feeds 1 and, past it, 2.
        let dag = dag(&[&[], &[0], &[0, 1]]);
        assert_eq!(
            dag.stages,
            [vec![Vertex(0)], vec![Vertex(1), Pass(0)], vec![Vertex(2)]]
        );
        assert_eq!(links(&dag), [(0, 0, 0), (0, 0, 1), (1, 0, 0), (1, 1, 0)]);
    }

    #[test]
    fn shares_one_line_among_the_far_consumers_of_a_vertex() {
        let dag = dag(&[&[], &[0], &[0, 1], &[0, 2]]);
        let passes = |stage: usize| {
            let slots = dag.stages[stage].iter();
            slots.filter(|slot| **slot == Pass(0)).count()
        };
        assert_eq!((passes(1), passes(2)), (1, 1));
    }

    #[test]
    fn keeps_independent_flows_apart_and_in_order() {
        let dag = dag(&[&[], &[], &[0], &[1]]);
        assert_eq!(dag.stages, [[Vertex(0), Vertex(1)], [Vertex(2), Vertex(3)]]);
    }

    #[test]
    fn puts_a_vertex_next_to_what_feeds_it() {
        // 2 reads the lower source and 3 the upper one.
        let dag = dag(&[&[], &[], &[1], &[0]]);
        assert_eq!(dag.stages[1], [Vertex(3), Vertex(2)]);
    }

    #[test]
    fn places_every_vertex_once_whatever_the_shape() {
        // Every vertex reads from all before it; one names itself and a later one.
        let mut inputs: Vec<BTreeSet<usize>> = (0..12).map(|n| (0..n).collect()).collect();
        inputs[3].extend([3, 7]);
        let dag = Dag::new(&inputs);
        let mut vertices: Vec<usize> = dag
            .stages
            .iter()
            .flatten()
            .filter_map(|slot| match slot {
                Vertex(vertex) => Some(*vertex),
                Pass(_) => None,
            })
            .collect();
        vertices.sort_unstable();
        assert_eq!(vertices, (0..12).collect::<Vec<_>>());
        assert_eq!(dag.stages.len(), 12);
    }

    #[test]
    fn has_nothing_for_a_job_without_vertices() {
        let dag = dag(&[]);
        assert!(dag.stages.is_empty());
        assert_eq!(dag.step(0, Direction::Right), None);
    }

    #[test]
    fn moves_along_the_lines_and_within_a_stage() {
        // 0 feeds 1 and 2, which feed 3; 4 is a flow of its own, 5 reads it.
        let dag = dag(&[&[], &[0], &[0], &[1, 2], &[], &[4]]);
        use Direction::{Down, Left, Right, Up};
        assert_eq!(dag.step(0, Right), Some(1));
        assert_eq!(dag.step(2, Right), Some(3));
        assert_eq!(dag.step(3, Left), Some(1));
        assert_eq!(dag.step(1, Down), Some(2));
        assert_eq!(dag.step(2, Up), Some(1));
        assert_eq!(dag.step(1, Up), None);
        assert_eq!(dag.step(0, Down), Some(4));
        assert_eq!(dag.step(0, Left), None);
        // No line leaves 5, so right leads on to the next stage.
        assert_eq!(dag.step(5, Right), Some(3));
        assert_eq!(dag.step(3, Right), None);
    }
}
