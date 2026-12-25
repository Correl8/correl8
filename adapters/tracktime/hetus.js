// The codes of a time use diary: Harmonised European Time Use Surveys (HETUS), with a few of TrackTime's own.
// The names are values in the index, so they can't be changed, misspellings included.

const ACTIVITIES = {
  '01': 'Sleep',
  '02': 'Eating',
  '03': 'Other personal care',
  11: 'Main job and second job',
  12: 'Activities related to employment',
  21: 'School and university',
  22: 'Free time study',
  30: 'Unspecified household and family care',
  31: 'Food management',
  32: 'Household upkeep',
  33: 'Care for textiles',
  34: 'Gardening and pet care',
  35: 'Construction and repairs',
  36: 'Shopping and services',
  37: 'Household management',
  38: 'Childcare',
  39: 'Help to an adult household member',
  41: 'Organisational work',
  42: 'Informal help to other households',
  43: 'Participatory and religious activities',
  51: 'Social life',
  52: 'Entertainment and culture',
  53: 'Resting - time out',
  61: 'Physical excercise',
  62: 'Productive excercise',
  63: 'Sports related activities',
  71: 'Arts and hobbies',
  72: 'Computing',
  73: 'Games',
  81: 'Reading',
  82: 'TV, video and DVD',
  83: 'Radio and recordings',
  90: 'Other or unspecified travel purpose',
  91: 'Travel to/from work',
  92: 'Travel related to study',
  93: 'Travel r. to shopping, services, childcare &c.',
  94: 'Travel related to voluntary work and meetings',
  95: 'Travel related to social life',
  96: 'Travel related to other leisure',
  98: 'Travel related to changing locality',
  99: 'Other unspecified time use',
}

/** By the first digit of the activity, except for 99. */
const CATEGORIES = [
  'Personal care',
  'Employment',
  'Study',
  'Household and family care',
  'Voluntary work and meetings',
  'Social life and entertainment',
  'Sports and outdoor activities',
  'Hobbies',
  'Mass media',
  'Travel by purpose',
]

const LOCATIONS = {
  10: 'Unspecified',
  11: 'Home',
  12: 'Second home',
  13: 'Workplace/school',
  14: 'Other\'s home',
  15: 'Restaurant',
  16: 'Shop, market',
  17: 'Hotel, camping',
  19: 'Other',
  20: 'Unspecified',
  21: 'Walking, waiting',
  22: 'Bicycle',
  23: 'Motorbike',
  24: 'Car',
  29: 'Other private',
  31: 'Public transport',
}

/** One bit each: 1, 2, 4 … */
const COMPANY = ['alone', 'partner', 'parent', 'kids', 'family', 'others']

// A code that isn't in a table is stored without a name.

export function activity(id) {
  const name = ACTIVITIES[id]
  const category = Number(id) === 99 ? 'Unspecified' : CATEGORIES[Math.floor(id / 10)]
  return { id, name, category: name && category }
}

export const place = (id) => ({ id, name: LOCATIONS[id] })

export const company = (id) => ({ id, name: COMPANY.filter((_, bit) => id & (1 << bit)) })
